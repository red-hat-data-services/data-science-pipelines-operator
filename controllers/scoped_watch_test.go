//go:build test_all || test_unit

package controllers

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	dspav1 "github.com/opendatahub-io/data-science-pipelines-operator/api/v1"
	"github.com/opendatahub-io/data-science-pipelines-operator/controllers/config"
	routev1 "github.com/openshift/api/route/v1"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	coordv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/yaml"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/kustomize/api/krusty"
	"sigs.k8s.io/kustomize/kyaml/filesys"
)

func TestDSPAWatchStartsWithOnlyDSPAReadPermissions(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, routev1.AddToScheme(scheme))
	require.NoError(t, dspav1.AddToScheme(scheme))

	env := &envtest.Environment{CRDDirectoryPaths: []string{
		filepath.Join("..", "config", "crd", "bases"),
		filepath.Join("..", "config", "crd", "external"),
	}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, env.Stop()) })

	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	const name = "dspa-discovery-test"
	user, err := env.AddUser(envtest.User{Name: name}, cfg)
	require.NoError(t, err)
	discovery := scopedDiscoveryRole(t)
	require.NoError(t, admin.Create(ctx, discovery))
	require.NoError(t, admin.Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: discovery.Name},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: name}},
	}))
	require.NoError(t, admin.Create(ctx, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"get"}},
		},
	}))
	require.NoError(t, admin.Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: rbacv1.UserKind, Name: name}},
	}))

	mgr, err := ctrl.NewManager(user.Config(), ctrl.Options{Scheme: scheme, MetricsBindAddress: "0"})
	require.NoError(t, err)
	direct, err := client.New(user.Config(), client.Options{Scheme: scheme, Mapper: mgr.GetRESTMapper()})
	require.NoError(t, err)
	require.NoError(t, admin.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "fixture", Namespace: "default"}}))
	require.NoError(t, direct.Get(ctx, client.ObjectKey{Namespace: "default", Name: "fixture"}, &corev1.Secret{}))
	require.True(t, k8serr.IsForbidden(direct.Get(ctx, client.ObjectKey{Namespace: "kube-system", Name: "fixture"}, &corev1.Secret{})))
	require.True(t, k8serr.IsForbidden(direct.List(ctx, &corev1.SecretList{})))

	attempts := make(chan error, 1)
	reconciler := &DSPAReconciler{
		Client: &observedStatusClient{Client: direct, attempts: attempts},
		Scheme: scheme, Log: ctrl.Log, PlatformManagedRBAC: true,
	}
	require.NoError(t, reconciler.SetupWithManager(mgr))

	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	t.Cleanup(func() { require.NoError(t, <-done) })

	// An unsupported DSP version produces a status update without needing any operands.
	dspa := &dspav1.DataSciencePipelinesApplication{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "default"},
	}
	dspa.Spec.DSPVersion = "unsupported"
	dspa.Spec.ObjectStorage = &dspav1.ObjectStorage{}
	require.NoError(t, admin.Create(ctx, dspa))
	select {
	case err := <-attempts:
		require.True(t, k8serr.IsForbidden(err), "expected DSPO to attempt status before the grant: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("DSPO did not attempt to update unsupported DSPA status")
	}

	role := &rbacv1.Role{}
	require.NoError(t, admin.Get(ctx, client.ObjectKey{Namespace: "default", Name: name}, role))
	role.Rules = append(role.Rules, rbacv1.PolicyRule{
		APIGroups: []string{dspav1.GroupVersion.Group}, Resources: []string{"datasciencepipelinesapplications/status"}, Verbs: []string{"update"},
	})
	require.NoError(t, admin.Update(ctx, role))

	key := client.ObjectKeyFromObject(dspa)
	require.Eventually(t, func() bool {
		var current dspav1.DataSciencePipelinesApplication
		if err := admin.Get(ctx, key, &current); err != nil {
			return false
		}
		for _, condition := range current.Status.Conditions {
			if condition.Type == "Ready" && condition.Reason == config.UnsupportedVersion {
				return true
			}
		}
		return false
	}, 10*time.Second, 100*time.Millisecond, "DSPO should report the unsupported version after the status grant arrives")
}

type observedStatusClient struct {
	client.Client
	attempts chan<- error
}

func (c *observedStatusClient) Status() client.StatusWriter {
	return &observedStatusWriter{StatusWriter: c.Client.Status(), attempts: c.attempts}
}

type observedStatusWriter struct {
	client.StatusWriter
	attempts chan<- error
}

func (w *observedStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	err := w.StatusWriter.Update(ctx, obj, opts...)
	select {
	case w.attempts <- err:
	default:
	}
	return err
}

func TestScopedOverlayAuthorizesWebhookWorkloadLifecycle(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dspav1.AddToScheme(scheme))

	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "config", "crd", "bases")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, env.Stop()) })
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	require.NoError(t, err)
	manager := installScopedWebhookTestOverlay(t, admin)
	namespace := manager.Namespace

	scoped := rest.CopyConfig(cfg)
	scoped.Impersonate = rest.ImpersonationConfig{
		UserName: "system:serviceaccount:" + namespace + ":" + manager.Spec.Template.Spec.ServiceAccountName,
		Groups:   []string{"system:authenticated", "system:serviceaccounts", "system:serviceaccounts:" + namespace},
	}
	api, err := client.New(scoped, client.Options{Scheme: scheme})
	require.NoError(t, err)
	reconciler := &DSPAReconciler{
		Client: api, Scheme: scheme, Log: ctrl.Log, TemplatesPath: "../config/internal/", PlatformManagedRBAC: true,
	}
	params := &DSPAParams{DSPONamespace: namespace, WebhookName: k8sWebhookName}
	originalImage := viper.Get(config.APIServerImagePath)
	t.Cleanup(func() { viper.Set(config.APIServerImagePath, originalImage) })
	viper.Set(config.APIServerImagePath, "quay.io/example/webhook:initial")
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.NoError(c, reconciler.ReconcileWebhook(ctx, params))
	}, 10*time.Second, 100*time.Millisecond)

	key := client.ObjectKey{Namespace: namespace, Name: k8sWebhookName}
	deployment := &appsv1.Deployment{}
	require.NoError(t, admin.Get(ctx, key, deployment))
	require.Equal(t, "quay.io/example/webhook:initial", deployment.Spec.Template.Spec.Containers[0].Image)
	require.NoError(t, admin.Get(ctx, key, &corev1.Service{}))
	require.NoError(t, admin.Get(ctx, key, &corev1.ServiceAccount{}))

	const updatedImage = "quay.io/example/webhook:updated"
	viper.Set(config.APIServerImagePath, updatedImage)
	require.NoError(t, reconciler.ReconcileWebhook(ctx, params))
	require.NoError(t, admin.Get(ctx, key, deployment))
	require.Equal(t, updatedImage, deployment.Spec.Template.Spec.Containers[0].Image)
	require.True(t, k8serr.IsForbidden(api.List(ctx, &corev1.SecretList{})))
}

func installScopedWebhookTestOverlay(t *testing.T, admin client.Client) *appsv1.Deployment {
	t.Helper()
	ctx := t.Context()
	overlay, err := krusty.MakeKustomizer(krusty.MakeDefaultOptions()).Run(
		filesys.MakeFsOnDisk(), filepath.Join("..", "config", "overlays", "rhoai-scoped"),
	)
	require.NoError(t, err)
	rendered, err := overlay.AsYaml()
	require.NoError(t, err)

	var bindingsAndRoles []*unstructured.Unstructured
	manager := &appsv1.Deployment{}
	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(rendered), 4096)
	for {
		object := &unstructured.Unstructured{}
		err := decoder.Decode(object)
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		switch {
		case object.GetKind() == "Deployment" && object.GetName() == operatorName:
			require.NoError(t, runtime.DefaultUnstructuredConverter.FromUnstructured(object.Object, manager))
		case object.GroupVersionKind().Group == rbacv1.GroupName || object.GetKind() == "ServiceAccount":
			bindingsAndRoles = append(bindingsAndRoles, object)
		}
	}
	require.NotEmpty(t, manager.Namespace)
	require.NotEmpty(t, manager.Spec.Template.Spec.ServiceAccountName)
	require.NoError(t, admin.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: manager.Namespace}}))
	for _, object := range bindingsAndRoles {
		require.NoError(t, admin.Create(ctx, object), "install %s %s", object.GetKind(), object.GetName())
	}
	require.NoError(t, admin.Create(ctx, manager))
	return manager
}

func scopedDiscoveryRole(t *testing.T) *rbacv1.ClusterRole {
	t.Helper()
	file, err := os.Open(filepath.Join("..", "config", "overlays", "rhoai-scoped", "scoped-rbac.yaml"))
	require.NoError(t, err)
	defer file.Close()

	decoder := yaml.NewYAMLOrJSONDecoder(file, 4096)
	for {
		var role rbacv1.ClusterRole
		err := decoder.Decode(&role)
		if err == io.EOF {
			t.Fatal("discovery ClusterRole is absent from the scoped overlay")
		}
		require.NoError(t, err)
		if role.Kind == "ClusterRole" && role.Name == "data-science-pipelines-operator-discovery" {
			return &role
		}
	}
}

func TestScopedRBACReportTracksCurrentPod(t *testing.T) {
	ctx, _, reconciler := CreateNewTestObjects()
	key := client.ObjectKey{Namespace: "applications", Name: scopedRBACLease}
	require.NoError(t, ReportScopedRBAC(ctx, reconciler.Client, key.Namespace, "previous-pod", "previous-uid"))
	require.NoError(t, ReportScopedRBAC(ctx, reconciler.Client, key.Namespace, "new-pod", "new-uid"))

	lease := &coordv1.Lease{}
	require.NoError(t, reconciler.Get(ctx, key, lease))
	require.NotNil(t, lease.Spec.HolderIdentity)
	require.Equal(t, "new-pod/new-uid", *lease.Spec.HolderIdentity)
}

func TestScopedRBACReportRequiresPodIdentity(t *testing.T) {
	ctx, _, reconciler := CreateNewTestObjects()

	require.ErrorContains(t, ReportScopedRBAC(ctx, reconciler.Client, "", "pod", "uid"), "pod identity")
	require.ErrorContains(t, ReportScopedRBAC(ctx, reconciler.Client, "applications", "", "uid"), "pod identity")
	require.ErrorContains(t, ReportScopedRBAC(ctx, reconciler.Client, "applications", "pod", ""), "pod identity")
}

func TestScopedRBACReportIsIdempotentForCurrentPod(t *testing.T) {
	ctx, _, reconciler := CreateNewTestObjects()
	key := client.ObjectKey{Namespace: "applications", Name: scopedRBACLease}
	identity := "pod/uid"
	lease := &coordv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
		Spec:       coordv1.LeaseSpec{HolderIdentity: &identity},
	}
	require.NoError(t, reconciler.Create(ctx, lease))

	version := lease.ResourceVersion
	require.NoError(t, ReportScopedRBAC(ctx, reconciler.Client, key.Namespace, "pod", "uid"))

	require.NoError(t, reconciler.Get(ctx, key, lease))
	require.NotNil(t, lease.Spec.HolderIdentity)
	require.Equal(t, identity, *lease.Spec.HolderIdentity)
	require.Equal(t, version, lease.ResourceVersion, "the current pod identity must not issue a redundant update")
}

func TestScopedMaintenanceTickReportsIdentityAndAppliesWebhook(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.DSPONamespace, params.WebhookName = testDSPONamespace, testWebhookName
	createScopedWebhookManager(t, reconciler)
	oldImage := viper.Get(config.APIServerImagePath)
	viper.Set(config.APIServerImagePath, "quay.io/example/platform-image")
	t.Cleanup(func() { viper.Set(config.APIServerImagePath, oldImage) })

	// Missing pod identity fails the tick.
	require.ErrorContains(t,
		ScopedMaintenanceTick(ctx, reconciler.Client, reconciler, testDSPONamespace, "", "uid"),
		"pod identity")

	key := client.ObjectKey{Namespace: testDSPONamespace, Name: scopedRBACLease}
	require.NoError(t, ScopedMaintenanceTick(ctx, reconciler.Client, reconciler, testDSPONamespace, "pod", "uid"))

	lease := &coordv1.Lease{}
	require.NoError(t, reconciler.Get(ctx, key, lease))
	require.NotNil(t, lease.Spec.HolderIdentity)
	require.Equal(t, "pod/uid", *lease.Spec.HolderIdentity)

	// The tick keeps the shared webhook workload running even with zero DSPAs.
	require.NoError(t, reconciler.Get(ctx, client.ObjectKey{Namespace: testDSPONamespace, Name: testWebhookName}, &appsv1.Deployment{}))
}

func TestScopedRBACReportRetriesConflicts(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, dspav1.AddToScheme(scheme))
	key := client.ObjectKey{Namespace: "applications", Name: scopedRBACLease}
	identity := "other/other"
	seed := &coordv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace},
		Spec:       coordv1.LeaseSpec{HolderIdentity: &identity},
	}

	conflicts := 0
	api := fake.NewClientBuilder().WithScheme(scheme).WithObjects(seed).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if conflicts == 0 {
					conflicts++
					return k8serr.NewConflict(
						schema.GroupResource{Group: "coordination.k8s.io", Resource: "leases"},
						key.Name, fmt.Errorf("simulated conflict"))
				}
				return c.Update(ctx, obj, opts...)
			},
		}).Build()

	require.NoError(t, ReportScopedRBAC(ctx, api, key.Namespace, "pod", "uid"))

	lease := &coordv1.Lease{}
	require.NoError(t, api.Get(ctx, key, lease))
	require.NotNil(t, lease.Spec.HolderIdentity)
	require.Equal(t, "pod/uid", *lease.Spec.HolderIdentity)
	require.Equal(t, 1, conflicts, "the conflict must have been retried exactly once")
}

func TestScopedRequeueClamp(t *testing.T) {
	assert.Equal(t, config.DefaultRequeueTime, scopedRequeueTime(true, 0))
	assert.Equal(t, config.DefaultRequeueTime, scopedRequeueTime(true, -time.Second))
	assert.Equal(t, 5*time.Second, scopedRequeueTime(true, 5*time.Second))
	assert.Equal(t, time.Duration(0), scopedRequeueTime(false, 0), "legacy mode keeps the configured requeue")
}

func TestScopedWatchPredicatesEnqueueDeletion(t *testing.T) {
	now := metav1.Now()
	alive := &dspav1.DataSciencePipelinesApplication{}
	deleting := &dspav1.DataSciencePipelinesApplication{ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now}}

	// The same composition SetupWithManager installs in scoped mode.
	predicates := scopedDSPAWatchPredicates()

	assert.False(t, predicates.Update(event.UpdateEvent{ObjectOld: alive, ObjectNew: alive.DeepCopy()}),
		"no-change updates are filtered")
	assert.True(t, predicates.Update(event.UpdateEvent{ObjectOld: alive, ObjectNew: deleting}),
		"deletion start must enqueue a reconcile")
	assert.True(t, predicates.Delete(event.DeleteEvent{Object: deleting}),
		"delete events must enqueue a reconcile")
}

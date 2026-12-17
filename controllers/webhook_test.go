//go:build test_all || test_unit

/*

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controllers

import (
	"context"
	"os"
	"testing"

	dspav1 "github.com/opendatahub-io/data-science-pipelines-operator/api/v1"
	"github.com/opendatahub-io/data-science-pipelines-operator/controllers/config"
	"github.com/opendatahub-io/data-science-pipelines-operator/controllers/dspastatus"
	"github.com/opendatahub-io/data-science-pipelines-operator/controllers/testutil"
	routev1 "github.com/openshift/api/route/v1"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	admv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

const (
	testDSPONamespace = "testDSPONamespace"
	testWebhookName   = "ds-pipelines-webhook"
)

func TestWebhookLifecycle(t *testing.T) {
	t.Setenv("DSPO_NAMESPACE", testDSPONamespace)
	t.Run("DeployWebhook", func(t *testing.T) {
		dspa := testutil.CreateTestDSPA()

		// Create Context, Fake Controller and Params
		ctx, params, reconciler := CreateNewTestObjects()
		err := params.ExtractParams(ctx, dspa, reconciler.Client, reconciler.Log)
		require.NoError(t, err)

		dspoDeployment := testutil.CreateTestDSPODeployment(params.DSPONamespace)
		err = reconciler.Client.Create(ctx, dspoDeployment)
		assert.NoError(t, err)

		// Assert Webhook Deployment doesn't yet exist
		deployment := &appsv1.Deployment{}
		created, err := reconciler.IsResourceCreated(ctx, deployment, testWebhookName, testDSPONamespace)
		assert.False(t, created)
		require.NoError(t, err)

		// Run test reconciliation
		err = reconciler.ReconcileWebhook(ctx, params)
		require.NoError(t, err)

		// Assert APIServer Deployment now exists
		deployment = &appsv1.Deployment{}
		created, err = reconciler.IsResourceCreated(ctx, deployment, testWebhookName, testDSPONamespace)
		assert.True(t, created)
		require.NoError(t, err)
	})

	t.Run("WebhookNotDeployedWithoutKubernetesPipelineStore", func(t *testing.T) {
		dspa := testutil.CreateEmptyDSPA()
		dspa.Name = "dspa-non-k8s"
		dspa.Namespace = "testnamespace"
		dspa.Spec.APIServer = &dspav1.APIServer{
			Deploy: true,
		}

		ctx, params, reconciler := CreateNewTestObjects()
		err := params.ExtractParams(ctx, dspa, reconciler.Client, reconciler.Log)
		require.NoError(t, err)

		dspoDeployment := testutil.CreateTestDSPODeployment(params.DSPONamespace)
		err = reconciler.Client.Create(ctx, dspoDeployment)
		assert.NoError(t, err)

		err = reconciler.Client.Create(ctx, dspa)
		assert.NoError(t, err)

		_, err = reconciler.Reconcile(ctx, ctrl.Request{
			NamespacedName: types.NamespacedName{
				Name:      dspa.Name,
				Namespace: dspa.Namespace,
			},
		})
		assert.NoError(t, err)

		// Webhook Deployment should NOT be created
		deployment := &appsv1.Deployment{}
		created, err := reconciler.IsResourceCreated(ctx, deployment, testWebhookName, testDSPONamespace)
		assert.False(t, created)
		require.NoError(t, err)
	})

	t.Run("WebhookRemovedWhenLastKubernetesDSPADeleted", func(t *testing.T) {
		dspa := testutil.CreateTestDSPA()

		ctx, params, reconciler := CreateNewTestObjects()
		err := params.ExtractParams(ctx, dspa, reconciler.Client, reconciler.Log)
		require.NoError(t, err)

		dspoDeployment := testutil.CreateTestDSPODeployment(params.DSPONamespace)
		err = reconciler.Client.Create(ctx, dspoDeployment)
		assert.NoError(t, err)

		controllerutil.AddFinalizer(dspa, finalizerName)

		// Create the DSPA resource in the fake client
		err = reconciler.Client.Create(ctx, dspa)
		assert.NoError(t, err)

		// First reconcile creates the webhook
		err = reconciler.ReconcileWebhook(ctx, params)
		require.NoError(t, err)

		deployment := &appsv1.Deployment{}
		created, err := reconciler.IsResourceCreated(ctx, deployment, testWebhookName, testDSPONamespace)
		assert.True(t, created)
		require.NoError(t, err)

		// Simulate deletion of last DSPA with kubernetes storage
		err = reconciler.Client.Delete(ctx, dspa)
		assert.NoError(t, err)

		_, err = reconciler.Reconcile(ctx, ctrl.Request{
			NamespacedName: types.NamespacedName{
				Name:      dspa.Name,
				Namespace: dspa.Namespace,
			},
		})
		assert.NoError(t, err)

		// Webhook should now be deleted
		deployment = &appsv1.Deployment{}
		created, err = reconciler.IsResourceCreated(ctx, deployment, testWebhookName, testDSPONamespace)
		assert.False(t, created)
		require.NoError(t, err)
	})

	t.Run("WebhookPersistsWhenNonKubernetesDSPADeleted", func(t *testing.T) {
		// First: create a DSPA with kubernetes PipelineStore to ensure webhook exists
		k8sDSPA := testutil.CreateTestDSPA()

		os.Setenv("DSPO_NAMESPACE", "testDSPONamespace")
		defer os.Unsetenv("DSPO_NAMESPACE")

		ctx, params, reconciler := CreateNewTestObjects()
		err := params.ExtractParams(ctx, k8sDSPA, reconciler.Client, reconciler.Log)
		require.NoError(t, err)

		dspoDeployment := testutil.CreateTestDSPODeployment(params.DSPONamespace)
		err = reconciler.Client.Create(ctx, dspoDeployment)
		assert.NoError(t, err)

		controllerutil.AddFinalizer(k8sDSPA, finalizerName)

		// Create the DSPA resource in the fake client
		err = reconciler.Client.Create(ctx, k8sDSPA)
		assert.NoError(t, err)

		err = reconciler.ReconcileWebhook(ctx, params)
		require.NoError(t, err)

		deployment := &appsv1.Deployment{}
		created, err := reconciler.IsResourceCreated(ctx, deployment, testWebhookName, testDSPONamespace)
		assert.True(t, created)
		require.NoError(t, err)

		//Create a DSPA with non-kubernetes PipelineStore
		nonK8sDSPA := testutil.CreateEmptyDSPA()
		nonK8sDSPA.Name = "dspa-non-k8s"
		nonK8sDSPA.Namespace = "testnamespace"
		nonK8sDSPA.Spec.APIServer = &dspav1.APIServer{
			Deploy: true,
		}

		err = reconciler.Client.Create(ctx, nonK8sDSPA)
		assert.NoError(t, err)

		// Simulate deletion of DSPA with non-kubernetes storage
		err = reconciler.Client.Delete(ctx, nonK8sDSPA)
		assert.NoError(t, err)

		_, err = reconciler.Reconcile(ctx, ctrl.Request{
			NamespacedName: types.NamespacedName{
				Name:      nonK8sDSPA.Name,
				Namespace: nonK8sDSPA.Namespace,
			},
		})
		assert.NoError(t, err)

		// Webhook should still exist
		deployment = &appsv1.Deployment{}
		created, err = reconciler.IsResourceCreated(ctx, deployment, testWebhookName, testDSPONamespace)
		assert.True(t, created)
		require.NoError(t, err)
	})

	t.Run("WebhookAnnotationsAreSet", func(t *testing.T) {
		dspa := testutil.CreateTestDSPA()

		ctx, params, reconciler := CreateNewTestObjects()
		err := params.ExtractParams(ctx, dspa, reconciler.Client, reconciler.Log)
		require.NoError(t, err)

		dspoDeployment := testutil.CreateTestDSPODeployment(params.DSPONamespace)
		err = reconciler.Client.Create(ctx, dspoDeployment)
		assert.NoError(t, err)

		params.WebhookAnnotations = map[string]string{
			"test.annotation/key1": "value1",
			"test.annotation/key2": "value2",
		}

		// Run test reconciliation
		err = reconciler.ReconcileWebhook(ctx, params)
		require.NoError(t, err)

		// Verify ValidatingWebhookConfiguration has annotations
		validatingWebhook := &admv1.ValidatingWebhookConfiguration{}
		err = reconciler.Client.Get(ctx, types.NamespacedName{Name: "pipelineversions.pipelines.kubeflow.org"}, validatingWebhook)
		require.NoError(t, err)
		assert.Equal(t, "value1", validatingWebhook.Annotations["test.annotation/key1"])
		assert.Equal(t, "value2", validatingWebhook.Annotations["test.annotation/key2"])

		// Verify MutatingWebhookConfiguration has annotations
		mutatingWebhook := &admv1.MutatingWebhookConfiguration{}
		err = reconciler.Client.Get(ctx, types.NamespacedName{Name: "pipelineversions.pipelines.kubeflow.org"}, mutatingWebhook)
		require.NoError(t, err)
		assert.Equal(t, "value1", mutatingWebhook.Annotations["test.annotation/key1"])
		assert.Equal(t, "value2", mutatingWebhook.Annotations["test.annotation/key2"])
	})
}

func TestScopedWebhookUsesPlatformImageAndCreatesOnlyNamespacedResources(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.DSPONamespace, params.WebhookName = testDSPONamespace, testWebhookName
	params.APIServer = &dspav1.APIServer{Image: "quay.io/example/project-image"}
	const trustedImage = "quay.io/example/platform-image"
	oldImage := viper.Get(config.APIServerImagePath)
	viper.Set(config.APIServerImagePath, trustedImage)
	t.Cleanup(func() { viper.Set(config.APIServerImagePath, oldImage) })
	createScopedWebhookManager(t, reconciler)

	require.NoError(t, reconciler.ReconcileWebhook(ctx, params))

	deployment := &appsv1.Deployment{}
	require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Name: testWebhookName, Namespace: testDSPONamespace}, deployment))
	require.Len(t, deployment.Spec.Template.Spec.Containers, 1)
	container := deployment.Spec.Template.Spec.Containers[0]
	assert.Equal(t, trustedImage, container.Image)
	require.NotNil(t, container.ReadinessProbe)
	require.NotNil(t, container.ReadinessProbe.TCPSocket)
	assert.Equal(t, "webhook", container.ReadinessProbe.TCPSocket.Port.StrVal)
	assert.Equal(t, "quay.io/example/project-image", params.APIServer.Image)

	var configObjects admv1.ValidatingWebhookConfigurationList
	require.NoError(t, reconciler.List(ctx, &configObjects))
	assert.Empty(t, configObjects.Items)
	var bindings rbacv1.ClusterRoleBindingList
	require.NoError(t, reconciler.List(ctx, &bindings))
	assert.Empty(t, bindings.Items)
}

func TestScopedNativeAPIOnlyLocksTheDeploymentApply(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	t.Setenv("DSPO_NAMESPACE", testDSPONamespace)
	oldImage := viper.Get(config.APIServerImagePath)
	viper.Set(config.APIServerImagePath, "quay.io/example/platform-image")
	t.Cleanup(func() { viper.Set(config.APIServerImagePath, oldImage) })

	dspa := testutil.CreateTestDSPA()
	dspa.SetGroupVersionKind(dspaOwnerGVK)
	dspa.Spec.APIServer.Deploy = true
	dspa.Spec.APIServer.PipelineStore = "kubernetes"
	dspa.Spec.APIServer.EnableRoute = false
	require.NoError(t, params.ExtractParams(ctx, dspa, reconciler.Client, reconciler.Log))
	createScopedWebhookManager(t, reconciler)
	require.NoError(t, reconciler.Create(ctx, &admv1.MutatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: pipelineVersionWebhookName},
		Webhooks:   []admv1.MutatingWebhook{{ClientConfig: admv1.WebhookClientConfig{CABundle: []byte("fixture")}}},
	}))
	require.NoError(t, reconciler.Create(ctx, &admv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: pipelineVersionWebhookName},
		Webhooks:   []admv1.ValidatingWebhook{{ClientConfig: admv1.WebhookClientConfig{CABundle: []byte("fixture")}}},
	}))
	api := &webhookLockObserver{Client: reconciler.Client, reconciler: reconciler}
	reconciler.Client = api

	ready, err := reconciler.reconcileAPIWithWebhook(ctx, dspa, params, dspastatus.NewDSPAStatus(dspa))
	require.NoError(t, err)
	require.True(t, ready)
	require.True(t, api.deploymentLocked, "the webhook reconcile and native Deployment apply hold the shared lock")
	require.True(t, api.routeUnlocked, "project Route reconciliation must not take the shared lock")
}

func TestScopedNativeAPIDeploymentWaitsForPlatformAdmission(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	t.Setenv("DSPO_NAMESPACE", testDSPONamespace)
	oldImage := viper.Get(config.APIServerImagePath)
	viper.Set(config.APIServerImagePath, "quay.io/example/platform-image")
	t.Cleanup(func() { viper.Set(config.APIServerImagePath, oldImage) })

	dspa := testutil.CreateTestDSPA()
	dspa.SetGroupVersionKind(dspaOwnerGVK)
	dspa.Spec.APIServer.Deploy = true
	dspa.Spec.APIServer.PipelineStore = "kubernetes"
	dspa.Spec.APIServer.EnableRoute = false
	require.NoError(t, params.ExtractParams(ctx, dspa, reconciler.Client, reconciler.Log))
	createScopedWebhookManager(t, reconciler)
	// No admission registrations exist: the platform has not provisioned
	// admission yet, so the native API Deployment must not be applied.
	api := &webhookLockObserver{Client: reconciler.Client, reconciler: reconciler}
	reconciler.Client = api

	ready, err := reconciler.reconcileAPIWithWebhook(ctx, dspa, params, dspastatus.NewDSPAStatus(dspa))
	require.NoError(t, err)
	require.False(t, ready)
	require.False(t, api.deploymentApplied, "the native API Deployment must wait for platform admission")
}

type webhookLockObserver struct {
	client.Client
	reconciler        *DSPAReconciler
	deploymentLocked  bool
	deploymentApplied bool
	routeUnlocked     bool
}

func (c *webhookLockObserver) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := c.Client.Get(ctx, key, obj, opts...)
	switch target := obj.(type) {
	case *appsv1.Deployment:
		if err == nil && key.Name == k8sWebhookName {
			target.Status.Conditions = []appsv1.DeploymentCondition{{Type: appsv1.DeploymentAvailable, Status: corev1.ConditionTrue}}
		}
	case *routev1.Route:
		c.routeUnlocked = !c.locked()
	}
	return err
}

func (c *webhookLockObserver) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if obj.GetObjectKind().GroupVersionKind().Kind == "Deployment" && obj.GetNamespace() != testDSPONamespace {
		c.deploymentLocked = c.locked()
		c.deploymentApplied = true
	}
	return c.Client.Create(ctx, obj, opts...)
}

func (c *webhookLockObserver) locked() bool {
	if c.reconciler.webhookWorkloadMu.TryLock() {
		c.reconciler.webhookWorkloadMu.Unlock()
		return false
	}
	return true
}

func TestScopedWebhookDeploymentHasNonblockingOwnerReference(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.DSPONamespace, params.WebhookName = testDSPONamespace, testWebhookName
	oldImage := viper.Get(config.APIServerImagePath)
	viper.Set(config.APIServerImagePath, "quay.io/example/platform-image")
	t.Cleanup(func() { viper.Set(config.APIServerImagePath, oldImage) })
	owner := testutil.CreateTestDSPODeployment(params.DSPONamespace)
	owner.UID = "operator-deployment-uid"
	require.NoError(t, reconciler.Create(ctx, owner))

	require.NoError(t, reconciler.ReconcileWebhook(ctx, params))

	deployment := &appsv1.Deployment{}
	require.NoError(t, reconciler.Get(ctx, types.NamespacedName{Name: testWebhookName, Namespace: testDSPONamespace}, deployment))
	ref := metav1.GetControllerOf(deployment)
	require.NotNil(t, ref)
	assert.Equal(t, "apps/v1", ref.APIVersion)
	assert.Equal(t, "Deployment", ref.Kind)
	assert.Equal(t, owner.UID, ref.UID)
	assert.Nil(t, ref.BlockOwnerDeletion)
}

func createScopedWebhookManager(t *testing.T, reconciler *DSPAReconciler) *appsv1.Deployment {
	t.Helper()
	manager := testutil.CreateTestDSPODeployment(testDSPONamespace)
	manager.UID = "scoped-manager"
	require.NoError(t, reconciler.Create(t.Context(), manager))
	return manager
}

func createOwnedScopedWebhookBackend(t *testing.T, reconciler *DSPAReconciler) *appsv1.Deployment {
	t.Helper()
	manager := createScopedWebhookManager(t, reconciler)
	backend := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Name: testWebhookName, Namespace: testDSPONamespace,
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(manager, appsv1.SchemeGroupVersion.WithKind("Deployment"))},
	}}
	require.NoError(t, reconciler.Create(t.Context(), backend))
	return backend
}

func TestScopedWebhookApplyRejectsForeignService(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.DSPONamespace, params.WebhookName = testDSPONamespace, testWebhookName
	createScopedWebhookManager(t, reconciler)
	oldImage := viper.Get(config.APIServerImagePath)
	viper.Set(config.APIServerImagePath, "quay.io/example/platform-image")
	t.Cleanup(func() { viper.Set(config.APIServerImagePath, oldImage) })
	service := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: testWebhookName, Namespace: testDSPONamespace}}
	require.NoError(t, reconciler.Create(ctx, service))

	require.ErrorContains(t, reconciler.ReconcileWebhook(ctx, params), "not controlled by DSPO")
	require.NoError(t, reconciler.Get(ctx, client.ObjectKeyFromObject(service), service))
	require.Empty(t, service.OwnerReferences)
}

func TestScopedDSPADeletionWaitsForSupportedNativeAPI(t *testing.T) {
	ctx, _, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	dspa, server := createScopedNativeAPI(t, reconciler)
	server.UID = "api-uid"
	server.Finalizers = []string{"test.example/hold-api"}
	require.NoError(t, reconciler.Update(ctx, server))
	require.NoError(t, reconciler.Delete(ctx, dspa))
	recorder := &deleteOptionsRecorder{Client: reconciler.Client}
	reconciler.Client = recorder
	key := client.ObjectKeyFromObject(dspa)
	request := ctrl.Request{NamespacedName: key}

	result, err := reconciler.Reconcile(ctx, request)
	require.NoError(t, err)
	require.Positive(t, result.RequeueAfter)
	require.NoError(t, reconciler.Get(ctx, key, dspa))
	require.Contains(t, dspa.Finalizers, finalizerName)
	require.NotNil(t, recorder.options.PropagationPolicy)
	require.Equal(t, metav1.DeletePropagationForeground, *recorder.options.PropagationPolicy)
	require.NotNil(t, recorder.options.Preconditions)
	require.NotNil(t, recorder.options.Preconditions.UID)
	require.Equal(t, server.UID, *recorder.options.Preconditions.UID)
}

func TestScopedDSPADeletionBeforeNativeAPIExists(t *testing.T) {
	ctx, _, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	dspa := &dspav1.DataSciencePipelinesApplication{
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "project", Finalizers: []string{finalizerName}},
		Spec:       dspav1.DSPASpec{DSPVersion: "v2", APIServer: &dspav1.APIServer{PipelineStore: "kubernetes"}},
	}
	require.NoError(t, reconciler.Create(ctx, dspa))
	require.NoError(t, reconciler.Delete(ctx, dspa))
	key := client.ObjectKeyFromObject(dspa)

	_, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: key})
	require.NoError(t, err)
	require.True(t, k8serr.IsNotFound(reconciler.Get(ctx, key, dspa)))
}

type deleteOptionsRecorder struct {
	client.Client
	options client.DeleteOptions
}

func (c *deleteOptionsRecorder) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	c.options.ApplyOptions(opts)
	return c.Client.Delete(ctx, obj, opts...)
}

func TestScopedDSPADeletionWaitsForNativeAPIAfterVersionBecomesUnsupported(t *testing.T) {
	ctx, _, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	dspa, api := createUnsupportedDSPAWithNativeAPI(t, reconciler)
	api.Finalizers = []string{"test.example/hold-api"}
	require.NoError(t, reconciler.Update(ctx, api))
	require.NoError(t, reconciler.Delete(ctx, dspa))
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: dspa.Namespace, Name: dspa.Name}}
	apiKey := types.NamespacedName{Namespace: api.Namespace, Name: api.Name}

	for range 2 {
		result, err := reconciler.Reconcile(ctx, request)
		require.NoError(t, err)
		require.Positive(t, result.RequeueAfter)
		require.NoError(t, reconciler.Get(ctx, request.NamespacedName, dspa))
		require.Contains(t, dspa.Finalizers, finalizerName)
		require.NoError(t, reconciler.Get(ctx, apiKey, api))
		require.NotNil(t, api.DeletionTimestamp)
	}

	api.Finalizers = nil
	require.NoError(t, reconciler.Update(ctx, api))
	_, err := reconciler.Reconcile(ctx, request)
	require.NoError(t, err)
	require.True(t, k8serr.IsNotFound(reconciler.Get(ctx, request.NamespacedName, dspa)))
}

func TestScopedDSPADeletionPreservesAPIServerOwnedByAnotherDSPA(t *testing.T) {
	ctx, _, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	dspa, api := createUnsupportedDSPAWithNativeAPI(t, reconciler)
	api.OwnerReferences[0].UID = "different-dspa"
	require.NoError(t, reconciler.Update(ctx, api))
	require.NoError(t, reconciler.Delete(ctx, dspa))
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: dspa.Namespace, Name: dspa.Name}}

	_, err := reconciler.Reconcile(ctx, request)
	require.NoError(t, err)
	require.True(t, k8serr.IsNotFound(reconciler.Get(ctx, request.NamespacedName, dspa)))
	key := types.NamespacedName{Namespace: api.Namespace, Name: api.Name}
	require.NoError(t, reconciler.Get(ctx, key, api))
	require.Nil(t, api.DeletionTimestamp)
}

func createUnsupportedDSPAWithNativeAPI(t *testing.T, reconciler *DSPAReconciler) (*dspav1.DataSciencePipelinesApplication, *appsv1.Deployment) {
	t.Helper()
	dspa, deployment := createScopedNativeAPI(t, reconciler)
	dspa.Spec.DSPVersion = "unsupported"
	dspa.Spec.APIServer.PipelineStore = "database"
	require.NoError(t, reconciler.Update(t.Context(), dspa))
	return dspa, deployment
}

func createScopedNativeAPI(t *testing.T, reconciler *DSPAReconciler) (*dspav1.DataSciencePipelinesApplication, *appsv1.Deployment) {
	t.Helper()
	ctx := t.Context()
	dspa := &dspav1.DataSciencePipelinesApplication{
		ObjectMeta: metav1.ObjectMeta{Name: "sample", Namespace: "project", UID: "dspa-uid", Finalizers: []string{finalizerName}},
		Spec:       dspav1.DSPASpec{DSPVersion: "v2", APIServer: &dspav1.APIServer{PipelineStore: "kubernetes"}},
	}
	require.NoError(t, reconciler.Create(ctx, dspa))
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name: apiServerDefaultResourceNamePrefix + dspa.Name, Namespace: dspa.Namespace,
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(dspa, dspaOwnerGVK)},
		},
		Spec: appsv1.DeploymentSpec{Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "ds-pipeline-api-server", Args: []string{"--pipelinesStoreKubernetes=true"}}},
		}}},
	}
	require.NoError(t, reconciler.Create(ctx, deployment))
	return dspa, deployment
}

func TestScopedWebhookIsNotReadyBeforeAdmissionRegistration(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.DSPONamespace, params.WebhookName = testDSPONamespace, testWebhookName
	deployment := createOwnedScopedWebhookBackend(t, reconciler)
	deployment.Status.Conditions = []appsv1.DeploymentCondition{{
		Type: appsv1.DeploymentAvailable, Status: "True",
	}}
	require.NoError(t, reconciler.Status().Update(ctx, deployment))

	ready, _ := reconciler.checkWebhookStatus(ctx, params)
	assert.False(t, ready, "the webhook workload alone does not provide admission")

	const admissionName = "pipelineversions.pipelines.kubeflow.org"
	mutating := &admv1.MutatingWebhookConfiguration{}
	mutating.Name = admissionName
	mutating.Webhooks = []admv1.MutatingWebhook{{ClientConfig: admv1.WebhookClientConfig{CABundle: []byte("fixture")}}}
	require.NoError(t, reconciler.Create(ctx, mutating))

	validating := &admv1.ValidatingWebhookConfiguration{}
	validating.Name = admissionName
	validating.Webhooks = []admv1.ValidatingWebhook{{ClientConfig: admv1.WebhookClientConfig{CABundle: []byte("fixture")}}}
	validating.Finalizers = []string{"test.opendatahub.io/hold-registration"}
	require.NoError(t, reconciler.Create(ctx, validating))

	ready, _ = reconciler.checkWebhookStatus(ctx, params)
	assert.True(t, ready)

	require.NoError(t, reconciler.Delete(ctx, validating))
	ready, _ = reconciler.checkWebhookStatus(ctx, params)
	assert.False(t, ready, "a terminating registration cannot provide stable admission")
}

func TestScopedWebhookAdmissionReadyIsStrictAboutWebhookEntries(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.DSPONamespace, params.WebhookName = testDSPONamespace, testWebhookName
	deployment := createOwnedScopedWebhookBackend(t, reconciler)
	deployment.Status.Conditions = []appsv1.DeploymentCondition{{
		Type: appsv1.DeploymentAvailable, Status: "True",
	}}
	require.NoError(t, reconciler.Status().Update(ctx, deployment))

	const admissionName = "pipelineversions.pipelines.kubeflow.org"
	newConfigs := func(webhookCount int, caBundle []byte) (*admv1.MutatingWebhookConfiguration, *admv1.ValidatingWebhookConfiguration) {
		mutating := &admv1.MutatingWebhookConfiguration{}
		mutating.Name = admissionName
		for i := 0; i < webhookCount; i++ {
			mutating.Webhooks = append(mutating.Webhooks, admv1.MutatingWebhook{ClientConfig: admv1.WebhookClientConfig{CABundle: caBundle}})
		}
		validating := &admv1.ValidatingWebhookConfiguration{}
		validating.Name = admissionName
		for i := 0; i < webhookCount; i++ {
			validating.Webhooks = append(validating.Webhooks, admv1.ValidatingWebhook{ClientConfig: admv1.WebhookClientConfig{CABundle: caBundle}})
		}
		return mutating, validating
	}

	for name, tc := range map[string]struct {
		webhookCount int
		caBundle     []byte
		ready        bool
	}{
		"no webhook entries":      {webhookCount: 0, ready: false},
		"two webhook entries":     {webhookCount: 2, caBundle: []byte("fixture"), ready: true},
		"empty CA bundle":         {webhookCount: 1, ready: false},
		"exactly one with bundle": {webhookCount: 1, caBundle: []byte("fixture"), ready: true},
	} {
		t.Run(name, func(t *testing.T) {
			mutating, validating := newConfigs(tc.webhookCount, tc.caBundle)
			require.NoError(t, reconciler.Create(ctx, mutating))
			require.NoError(t, reconciler.Create(ctx, validating))
			t.Cleanup(func() {
				require.NoError(t, reconciler.Delete(ctx, mutating))
				require.NoError(t, reconciler.Delete(ctx, validating))
			})

			ready, _ := reconciler.checkWebhookStatus(ctx, params)
			assert.Equal(t, tc.ready, ready)
		})
	}
}

func TestScopedWebhookStatusReactsToBackendOwnership(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.DSPONamespace, params.WebhookName = testDSPONamespace, testWebhookName

	// A backend owned outside DSPO cannot provide admission.
	createScopedWebhookManager(t, reconciler)
	foreign := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: testWebhookName, Namespace: testDSPONamespace}}
	require.NoError(t, reconciler.Create(ctx, foreign))
	foreign.Status.Conditions = []appsv1.DeploymentCondition{{
		Type: appsv1.DeploymentAvailable, Status: "True",
	}}
	require.NoError(t, reconciler.Status().Update(ctx, foreign))
	ready, reason := reconciler.checkWebhookStatus(ctx, params)
	assert.False(t, ready)
	assert.Equal(t, config.FailingToDeploy, reason)
}

func TestScopedReconcileWebhookAcceptsLegacyBackend(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.DSPONamespace, params.WebhookName = testDSPONamespace, testWebhookName
	oldImage := viper.Get(config.APIServerImagePath)
	viper.Set(config.APIServerImagePath, "quay.io/example/platform-image")
	t.Cleanup(func() { viper.Set(config.APIServerImagePath, oldImage) })

	// A backend placed by legacy DSPO (manifestival marker) is accepted and
	// re-applied by the scoped reconcile during upgrade.
	manager := createScopedWebhookManager(t, reconciler)
	backend := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{
		Name: testWebhookName, Namespace: testDSPONamespace,
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(manager, appsv1.SchemeGroupVersion.WithKind("Deployment"))},
		Annotations:     map[string]string{"manifestival": "new"},
	}}
	require.NoError(t, reconciler.Create(ctx, backend))

	require.NoError(t, reconciler.ReconcileWebhook(ctx, params))
	require.NoError(t, reconciler.Get(ctx, client.ObjectKeyFromObject(backend), backend))
	service := &corev1.Service{}
	require.NoError(t, reconciler.Get(ctx, client.ObjectKey{Namespace: testDSPONamespace, Name: testWebhookName}, service))
}

func TestSharedWebhookApplyIsStableAcrossWriters(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.DSPONamespace, params.WebhookName = testDSPONamespace, testWebhookName
	params.DSPVersion = "v2"
	params.Name = "sample"
	oldImage := viper.Get(config.APIServerImagePath)
	viper.Set(config.APIServerImagePath, "quay.io/example/platform-image")
	t.Cleanup(func() { viper.Set(config.APIServerImagePath, oldImage) })
	createScopedWebhookManager(t, reconciler)

	// The tick writes with no DSPA context; a DSPA reconcile writes with a
	// DSPVersion. Both must produce byte-identical webhook objects or the
	// writers roll the pod forever.
	require.NoError(t, reconciler.ReconcileWebhook(ctx, params))
	first := &appsv1.Deployment{}
	key := client.ObjectKey{Namespace: testDSPONamespace, Name: testWebhookName}
	require.NoError(t, reconciler.Get(ctx, key, first))
	require.NotContains(t, first.Spec.Template.Labels, "dsp-version",
		"a DSPA-context apply must not introduce labels the tick cannot reproduce")

	tickParams := &DSPAParams{DSPONamespace: testDSPONamespace, WebhookName: testWebhookName}
	require.NoError(t, reconciler.ReconcileWebhook(ctx, tickParams))
	second := &appsv1.Deployment{}
	require.NoError(t, reconciler.Get(ctx, key, second))
	require.Equal(t, first.Spec.Template.Labels, second.Spec.Template.Labels,
		"the tick apply must not change the labels a DSPA-context apply wrote")
}

func TestScopedReconcileWebhookRequiresPlatformImage(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.DSPONamespace, params.WebhookName = testDSPONamespace, testWebhookName
	createScopedWebhookManager(t, reconciler)

	for _, image := range []any{"", config.DefaultImageValue} {
		oldImage := viper.Get(config.APIServerImagePath)
		viper.Set(config.APIServerImagePath, image)
		err := reconciler.ReconcileWebhook(ctx, params)
		viper.Set(config.APIServerImagePath, oldImage)
		require.ErrorContains(t, err, "platform API-server image is required")
	}
}

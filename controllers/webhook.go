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
	"fmt"
	"slices"

	dspav1 "github.com/opendatahub-io/data-science-pipelines-operator/api/v1"
	"github.com/opendatahub-io/data-science-pipelines-operator/controllers/config"
	admv1 "k8s.io/api/admissionregistration/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrs "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

var webhookTemplatesDir = "webhook/"

const operatorName = "data-science-pipelines-operator-controller-manager"
const pipelineVersionWebhookName = "pipelineversions.pipelines.kubeflow.org"

func (r *DSPAReconciler) deployedNativeAPIServer(ctx context.Context, dspa *dspav1.DataSciencePipelinesApplication) (*appsv1.Deployment, error) {
	if !controllerutil.ContainsFinalizer(dspa, finalizerName) {
		return nil, nil
	}
	server := &appsv1.Deployment{}
	key := client.ObjectKey{Namespace: dspa.Namespace, Name: apiServerDefaultResourceNamePrefix + dspa.Name}
	if err := r.Get(ctx, key, server); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(server, dspa) {
		return nil, nil
	}
	native, err := deploymentNeedsNativeAdmission(ctx, r.Client, server)
	if native {
		return server, nil
	}
	return nil, err
}

func deploymentNeedsNativeAdmission(ctx context.Context, reader client.Reader, server *appsv1.Deployment) (bool, error) {
	if usesNativeStore(server.Spec.Template.Spec) {
		return true, nil
	}

	// Earlier ReplicaSets can still serve native requests after a store change.
	selector, err := metav1.LabelSelectorAsSelector(server.Spec.Selector)
	if err != nil {
		return false, err
	}
	inDeployment := []client.ListOption{client.InNamespace(server.Namespace), client.MatchingLabelsSelector{Selector: selector}}
	replicaSets := &appsv1.ReplicaSetList{}
	if err := reader.List(ctx, replicaSets, inDeployment...); err != nil {
		return false, err
	}

	nativeReplicaSets := map[types.UID]struct{}{}
	for _, replicaSet := range replicaSets.Items {
		if !metav1.IsControlledBy(&replicaSet, server) || !usesNativeStore(replicaSet.Spec.Template.Spec) {
			continue
		}
		if replicaSet.Spec.Replicas != nil && *replicaSet.Spec.Replicas > 0 {
			return true, nil
		}
		nativeReplicaSets[replicaSet.UID] = struct{}{}
	}
	if len(nativeReplicaSets) == 0 {
		return false, nil
	}

	pods := &corev1.PodList{}
	if err := reader.List(ctx, pods, inDeployment...); err != nil {
		return false, err
	}
	for _, pod := range pods.Items {
		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			continue
		}
		if owner := metav1.GetControllerOf(&pod); owner != nil && owner.Kind == "ReplicaSet" {
			if _, exists := nativeReplicaSets[owner.UID]; exists {
				return true, nil
			}
		}
	}
	return false, nil
}

func usesNativeStore(spec corev1.PodSpec) bool {
	return slices.ContainsFunc(spec.Containers, func(container corev1.Container) bool {
		return container.Name == "ds-pipeline-api-server" && slices.Contains(container.Args, "--pipelinesStoreKubernetes=true")
	})
}

// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=mutatingwebhookconfigurations,verbs=create
// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=mutatingwebhookconfigurations,verbs=get;update;list;watch;patch;delete,resourceNames=pipelineversions.pipelines.kubeflow.org
// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=validatingwebhookconfigurations,verbs=create
// +kubebuilder:rbac:groups=admissionregistration.k8s.io,resources=validatingwebhookconfigurations,verbs=get;update;list;watch;patch;delete,resourceNames=pipelineversions.pipelines.kubeflow.org

func (r *DSPAReconciler) ReconcileWebhook(ctx context.Context, params *DSPAParams) error {
	log := r.Log.WithValues("namespace", params.DSPONamespace)
	manager, err := r.getWebhookManager(ctx, params.DSPONamespace)
	if err != nil {
		return err
	}

	log.Info("Applying Webhook Resources")
	if r.PlatformManagedRBAC {
		backend, err := r.getWebhookDeployment(ctx, params.DSPONamespace)
		if err != nil {
			return err
		}
		if backend != nil && !isScopedWebhookOwnedBy(backend, manager) {
			return fmt.Errorf("webhook Deployment %s is not controlled by DSPO", client.ObjectKeyFromObject(backend))
		}

		image := config.GetStringConfigWithDefault(config.APIServerImagePath, "")
		if image == "" || image == config.DefaultImageValue {
			return fmt.Errorf("platform API-server image is required for the shared webhook")
		}

		webhookParams := *params
		webhookParams.APIServer = &dspav1.APIServer{Image: image}
		owner := metav1.NewControllerRef(manager, manager.GroupVersionKind())
		// Garbage collection does not require the webhook to block deletion of DSPO.
		owner.BlockOwnerDeletion = nil
		api := &scopedWebhookApplyClient{Client: r.Client, manager: manager}
		for _, template := range []string{
			"webhook/sa_webhook.yaml.tmpl",
			"webhook/service.yaml.tmpl",
			"webhook/deployment.yaml.tmpl",
		} {
			if err := r.applySharedWebhook(api, manager, &webhookParams, template, func(resource *unstructured.Unstructured) error {
				resource.SetOwnerReferences([]metav1.OwnerReference{*owner})
				return nil
			}); err != nil {
				return err
			}
		}
	} else {
		err = r.ApplyDir(manager, params, webhookTemplatesDir)
	}
	if err != nil {
		return err
	}

	log.Info("Finished applying Webhook Resources")
	return nil
}

// Manifestival updates the object it reads with that object's resource version.
type scopedWebhookApplyClient struct {
	client.Client
	manager *appsv1.Deployment
}

func (c *scopedWebhookApplyClient) Get(ctx context.Context, key client.ObjectKey, object client.Object, opts ...client.GetOption) error {
	if err := c.Client.Get(ctx, key, object, opts...); err != nil {
		return err
	}
	if !isScopedWebhookOwnedBy(object, c.manager) {
		return fmt.Errorf("webhook resource %s is not controlled by DSPO", key)
	}
	return nil
}

func (c *scopedWebhookApplyClient) Update(ctx context.Context, object client.Object, opts ...client.UpdateOption) error {
	// Mutating writes must pass the same ownership check as reads so a
	// delete-and-recreate race cannot apply over a foreign object. Scoped mode
	// never deletes the shared webhook through this client.
	if !isScopedWebhookOwnedBy(object, c.manager) {
		return fmt.Errorf("webhook resource %s is not controlled by DSPO", client.ObjectKeyFromObject(object))
	}
	return c.Client.Update(ctx, object, opts...)
}

func isScopedWebhookOwnedBy(object client.Object, manager *appsv1.Deployment) bool {
	owner := metav1.GetControllerOf(object)
	return owner != nil && owner.UID != "" && owner.UID == manager.UID &&
		owner.APIVersion == appsv1.SchemeGroupVersion.String() && owner.Kind == "Deployment" &&
		owner.Name == manager.Name && object.GetNamespace() == manager.Namespace
}

func (r *DSPAReconciler) getWebhookManager(ctx context.Context, namespace string) (*appsv1.Deployment, error) {
	manager := &appsv1.Deployment{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: namespace, Name: operatorName}, manager); err != nil {
		return nil, err
	}
	manager.SetGroupVersionKind(appsv1.SchemeGroupVersion.WithKind("Deployment"))
	return manager, nil
}

func (r *DSPAReconciler) CleanUpWebhookIfUnused(ctx context.Context, dspa *dspav1.DataSciencePipelinesApplication, params *DSPAParams) error {
	log := r.Log.WithValues("namespace", params.DSPONamespace, "dspa_name", dspa.Name)
	hasK8sDSPAs, err := r.checkAvailableKubernetesDSPAs(ctx, dspa.Name, dspa.Namespace)
	if err != nil {
		log.Error(err, "Failed to check for other DSPAs with 'kubernetes' storage")
		return err
	}

	if !hasK8sDSPAs {
		log.Info("No other DSPAs with PipelineStore 'kubernetes' found. Cleaning up webhook resources.")
		if err := r.cleanupWebhookResources(ctx, params.DSPONamespace); err != nil {
			log.Error(err, "Failed to clean up webhook resources")
			return err
		}
	}

	log.Info("Webhook resources cleanup complete.")
	return nil
}

func (r *DSPAReconciler) getWebhookDeployment(ctx context.Context, namespace string) (*appsv1.Deployment, error) {
	deployment := &appsv1.Deployment{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: namespace, Name: k8sWebhookName}, deployment); err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	return deployment, nil
}

// cleanupWebhookResources is legacy-mode-only: in scoped mode the shared
// webhook follows the operator lifecycle and the maintenance tick keeps it
// running, so it must not be deleted here.
func (r *DSPAReconciler) cleanupWebhookResources(ctx context.Context, namespace string) error {
	log := r.Log.WithValues("namespace", namespace)
	webhookNamespaced := types.NamespacedName{Name: k8sWebhookName, Namespace: namespace}

	if err := r.cleanupLegacyClusterWebhookResources(ctx, pipelineVersionWebhookName); err != nil {
		return err
	}

	// Delete Deployment
	if err := r.DeleteResourceIfItExists(ctx, &appsv1.Deployment{}, webhookNamespaced); err != nil {
		log.Error(err, "Failed to delete Deployment")
		return err
	}

	return r.cleanupWebhookService(ctx, namespace)
}

func (r *DSPAReconciler) cleanupWebhookService(ctx context.Context, namespace string) error {
	log := r.Log.WithValues("namespace", namespace)
	webhookNamespaced := types.NamespacedName{Name: k8sWebhookName, Namespace: namespace}
	if err := r.DeleteResourceIfItExists(ctx, &corev1.Service{}, webhookNamespaced); err != nil {
		log.Error(err, "Failed to delete Service")
		return err
	}

	if err := r.DeleteResourceIfItExists(ctx, &corev1.ServiceAccount{}, webhookNamespaced); err != nil {
		log.Error(err, "Failed to delete ServiceAccount")
		return err
	}

	return nil
}

func (r *DSPAReconciler) cleanupLegacyClusterWebhookResources(ctx context.Context, webhookConfigName string) error {
	log := r.Log
	// Delete MutatingWebhookConfiguration
	if err := r.DeleteResourceIfItExists(ctx, &admv1.MutatingWebhookConfiguration{}, types.NamespacedName{Name: webhookConfigName}); err != nil {
		log.Error(err, "Failed to delete MutatingWebhookConfiguration")
		return err
	}

	// Delete ValidatingWebhookConfiguration
	if err := r.DeleteResourceIfItExists(ctx, &admv1.ValidatingWebhookConfiguration{}, types.NamespacedName{Name: webhookConfigName}); err != nil {
		log.Error(err, "Failed to delete ValidatingWebhookConfiguration")
		return err
	}

	// Delete ClusterRole
	if err := r.DeleteResourceIfItExists(ctx, &rbacv1.ClusterRole{}, types.NamespacedName{Name: k8sWebhookName}); err != nil {
		log.Error(err, "Failed to delete ClusterRole")
		return err
	}

	// Delete ClusterRoleBinding
	if err := r.DeleteResourceIfItExists(ctx, &rbacv1.ClusterRoleBinding{}, types.NamespacedName{Name: k8sWebhookName}); err != nil {
		log.Error(err, "Failed to delete ClusterRoleBinding")
		return err
	}

	return nil
}

func (r *DSPAReconciler) platformWebhookAdmissionReady(ctx context.Context) bool {
	key := types.NamespacedName{Name: pipelineVersionWebhookName}
	mutating := &admv1.MutatingWebhookConfiguration{}
	validating := &admv1.ValidatingWebhookConfiguration{}
	if err := r.Get(ctx, key, mutating); err != nil {
		if apierrs.IsNotFound(err) {
			// Expected while the platform converges; anything else deserves
			// a default-verbosity log.
			r.Log.V(1).Error(err, "Read platform mutating webhook")
		} else {
			r.Log.Error(err, "Read platform mutating webhook")
		}
		return false
	}
	if err := r.Get(ctx, key, validating); err != nil {
		if apierrs.IsNotFound(err) {
			r.Log.V(1).Error(err, "Read platform validating webhook")
		} else {
			r.Log.Error(err, "Read platform validating webhook")
		}
		return false
	}

	if len(mutating.Webhooks) != 1 || len(validating.Webhooks) != 1 {
		// The platform is expected to serve exactly one webhook of each kind for
		// pipelineversions. A transient or unexpected extra entry must not wedge
		// every DSPA in Deploying forever, but it is worth investigating.
		r.Log.V(1).Info("Platform webhook admission has an unexpected entry count",
			"mutatingWebhooks", len(mutating.Webhooks),
			"validatingWebhooks", len(validating.Webhooks))
	}

	return mutating.DeletionTimestamp.IsZero() && validating.DeletionTimestamp.IsZero() &&
		len(mutating.Webhooks) > 0 && len(mutating.Webhooks[0].ClientConfig.CABundle) > 0 &&
		len(validating.Webhooks) > 0 && len(validating.Webhooks[0].ClientConfig.CABundle) > 0
}

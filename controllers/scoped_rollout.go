package controllers

import (
	"context"
	"fmt"

	coordv1 "k8s.io/api/coordination/v1"
	k8serr "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const scopedRBACLease = "data-science-pipelines-operator-scoped-rbac"

// ScopedMaintenanceTick runs one pass of the scoped DSPO maintenance loop: it
// reports the current pod identity so the platform can confirm the scoped
// rollout, and keeps the shared webhook workload running even when no DSPA
// reconcile will (zero DSPAs, or only database-store DSPAs).
func ScopedMaintenanceTick(ctx context.Context, api client.Client, reconciler *DSPAReconciler, namespace, podName, podUID string) error {
	if err := ReportScopedRBAC(ctx, api, namespace, podName, podUID); err != nil {
		return fmt.Errorf("report scoped RBAC runtime: %w", err)
	}
	// The webhook lifecycle follows the operator: apply it on every pass so it
	// exists for as long as DSPO is installed. Serialized against DSPA
	// reconciles applying the same workload.
	reconciler.webhookWorkloadMu.Lock()
	defer reconciler.webhookWorkloadMu.Unlock()
	params := &DSPAParams{DSPONamespace: namespace, WebhookName: k8sWebhookName}
	if err := reconciler.ReconcileWebhook(ctx, params); err != nil {
		return fmt.Errorf("apply the shared webhook workload: %w", err)
	}
	return nil
}

// ReportScopedRBAC associates the scoped runtime with its current pod identity.
func ReportScopedRBAC(ctx context.Context, api client.Client, namespace, podName, podUID string) error {
	if namespace == "" || podName == "" || podUID == "" {
		return fmt.Errorf("scoped RBAC rollout requires the operator pod identity")
	}

	key := client.ObjectKey{Name: scopedRBACLease, Namespace: namespace}
	identity := podName + "/" + podUID

	return retry.OnError(retry.DefaultRetry, func(err error) bool {
		return k8serr.IsConflict(err) || k8serr.IsAlreadyExists(err)
	}, func() error {
		lease := &coordv1.Lease{}
		err := api.Get(ctx, key, lease)
		if k8serr.IsNotFound(err) {
			return api.Create(ctx, &coordv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: key.Name, Namespace: namespace},
				Spec:       coordv1.LeaseSpec{HolderIdentity: &identity},
			})
		}
		if err != nil {
			return err
		}

		if lease.Spec.HolderIdentity != nil && *lease.Spec.HolderIdentity == identity {
			return nil
		}

		lease.Spec.HolderIdentity = &identity

		return api.Update(ctx, lease)
	})
}

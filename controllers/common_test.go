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
	"testing"

	dspav1 "github.com/opendatahub-io/data-science-pipelines-operator/api/v1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	networkingv1 "k8s.io/api/networking/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestDeployCommonPolicies(t *testing.T) {
	testNamespace := "testnamespace"
	testDSPAName := "testdspa"
	expectedNetworkPolicyName := "ds-pipelines-testdspa"
	expectedEnvoyNetworkPolicyName := "ds-pipelines-envoy-testdspa"

	// Construct Basic DSPA Spec
	dspa := &dspav1.DataSciencePipelinesApplication{
		Spec: dspav1.DSPASpec{
			Database: &dspav1.Database{
				DisableHealthCheck: false,
				MariaDB: &dspav1.MariaDB{
					Deploy: true,
				},
			},
			ObjectStorage: &dspav1.ObjectStorage{
				DisableHealthCheck: false,
				Minio: &dspav1.Minio{
					Deploy: false,
					Image:  "someimage",
				},
			},
		},
	}

	// Enrich DSPA with name+namespace
	dspa.Name = testDSPAName
	dspa.Namespace = testNamespace

	// Create Context, Fake Controller and Params
	ctx, params, reconciler := CreateNewTestObjects()
	err := params.ExtractParams(ctx, dspa, reconciler.Client, reconciler.Log)
	assert.Nil(t, err)

	// Assert Common NetworkPolicies don't yet exist
	np := &networkingv1.NetworkPolicy{}
	created, err := reconciler.IsResourceCreated(ctx, np, expectedNetworkPolicyName, testNamespace)
	assert.False(t, created)
	assert.Nil(t, err)

	np = &networkingv1.NetworkPolicy{}
	created, err = reconciler.IsResourceCreated(ctx, np, expectedEnvoyNetworkPolicyName, testNamespace)
	assert.False(t, created)
	assert.Nil(t, err)

	// Run test reconciliation
	err = reconciler.ReconcileCommon(dspa, params)
	assert.Nil(t, err)

	// Assert Common NetworkPolicies now exist
	np = &networkingv1.NetworkPolicy{}
	created, err = reconciler.IsResourceCreated(ctx, np, expectedNetworkPolicyName, testNamespace)
	assert.True(t, created)
	assert.Nil(t, err)

	np = &networkingv1.NetworkPolicy{}
	created, err = reconciler.IsResourceCreated(ctx, np, expectedEnvoyNetworkPolicyName, testNamespace)
	assert.True(t, created)
	assert.Nil(t, err)
}

func TestScopedDSPAReconcileLeavesAuthDelegationToPlatform(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.Name, params.Namespace = "sample", "project"
	dspa := &dspav1.DataSciencePipelinesApplication{}
	dspa.Name, dspa.Namespace = params.Name, params.Namespace

	require.NoError(t, reconciler.ReconcileCommon(dspa, params))

	var bindings rbacv1.ClusterRoleBindingList
	require.NoError(t, reconciler.List(ctx, &bindings))
	require.Empty(t, bindings.Items)
}

func TestScopedDSPACleanupLeavesAuthDelegationToPlatform(t *testing.T) {
	ctx, params, reconciler := CreateNewTestObjects()
	reconciler.PlatformManagedRBAC = true
	params.Name, params.Namespace = "sample", "project"
	binding := &rbacv1.ClusterRoleBinding{}
	binding.Name = "ds-pipeline-ui-auth-delegator-project-sample"
	require.NoError(t, reconciler.Create(ctx, binding))

	require.NoError(t, reconciler.CleanUpCommon(params))
	require.NoError(t, reconciler.Get(ctx, client.ObjectKeyFromObject(binding), &rbacv1.ClusterRoleBinding{}))
}

package reconciler_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	apiv1 "github.com/xataio/xata-cnpg/api/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"xata/internal/envtestutil"
	"xata/services/branching-replica-operator/api/v1alpha1"
)

func TestStatusConditions(t *testing.T) {
	t.Parallel()

	t.Run("ready condition is false while the xvol is not known", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()

		withBranchingReplica(ctx, t, baseReplicaSpec(), func(t *testing.T, replica *v1alpha1.BranchingReplica) {
			// Expect the Ready condition of the BranchingReplica to be False,
			// awaiting the XVol
			envtestutil.RequireEventuallyTrue(t, func() bool {
				err := getK8SObject(ctx, replica.Name, replica)
				if err != nil {
					return false
				}
				c := meta.FindStatusCondition(replica.Status.Conditions, v1alpha1.BranchingReplicaReadyConditionType)
				if c == nil {
					return false
				}
				return c.Status == metav1.ConditionFalse && c.Reason == v1alpha1.AwaitingXVolReason
			})

			// Expect no error to be recorded, as awaiting the XVol is not a failure
			require.Empty(t, replica.Status.LastError)
		})
	})

	t.Run("ready condition is true once the xvol name is recorded", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()

		withBranchingReplica(ctx, t, baseReplicaSpec(), func(t *testing.T, replica *v1alpha1.BranchingReplica) {
			// Expect the Cluster to be created
			var cluster apiv1.Cluster
			envtestutil.RequireEventuallyNoErr(t, func() error {
				return getK8SObject(ctx, replica.Name, &cluster)
			})

			// Create the PVC of the primary instance, bound to a volume
			// backed by an XVol
			primary := replica.Name + "-1"
			createPVCAndXVol(ctx, t, primary)

			// Mark the Cluster as healthy
			setClusterStatus(ctx, t, &cluster, apiv1.ClusterStatus{
				Phase:          apiv1.PhaseHealthy,
				CurrentPrimary: primary,
			})

			// Expect the Ready condition of the BranchingReplica to turn True
			envtestutil.RequireEventuallyTrue(t, func() bool {
				err := getK8SObject(ctx, replica.Name, replica)
				if err != nil {
					return false
				}
				return meta.IsStatusConditionTrue(replica.Status.Conditions, v1alpha1.BranchingReplicaReadyConditionType)
			})
		})
	})

	t.Run("ready condition is false after a failed reconciliation", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()

		withBranchingReplica(ctx, t, baseReplicaSpec(), func(t *testing.T, replica *v1alpha1.BranchingReplica) {
			// Expect the Cluster to be created
			var cluster apiv1.Cluster
			envtestutil.RequireEventuallyNoErr(t, func() error {
				return getK8SObject(ctx, replica.Name, &cluster)
			})

			// Mark the Cluster as healthy without creating the PVC of its
			// primary instance, so that the XVol status update fails
			primary := replica.Name + "-1"
			setClusterStatus(ctx, t, &cluster, apiv1.ClusterStatus{
				Phase:          apiv1.PhaseHealthy,
				CurrentPrimary: primary,
			})

			// Expect the Ready condition of the BranchingReplica to turn False
			envtestutil.RequireEventuallyTrue(t, func() bool {
				err := getK8SObject(ctx, replica.Name, replica)
				if err != nil {
					return false
				}
				c := meta.FindStatusCondition(replica.Status.Conditions, v1alpha1.BranchingReplicaReadyConditionType)
				if c == nil {
					return false
				}
				return c.Status == metav1.ConditionFalse && c.Reason == v1alpha1.ReconciliationFailedReason
			})
		})
	})
}

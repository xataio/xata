package reconciler_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	apiv1 "github.com/xataio/xata-cnpg/api/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"xata/internal/envtestutil"
	"xata/services/branching-replica-operator/api/v1alpha1"
)

var xvolGVK = schema.GroupVersionKind{
	Group:   "xata.io",
	Version: "v1alpha1",
	Kind:    "Xvol",
}

func TestXVolStatus(t *testing.T) {
	t.Parallel()

	t.Run("primary xvol name is recorded once the cluster is healthy", func(t *testing.T) {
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
			xvolName := createPVCAndXVol(ctx, t, primary)

			// Mark the Cluster as healthy
			setClusterStatus(ctx, t, &cluster, apiv1.ClusterStatus{
				Phase:          apiv1.PhaseHealthy,
				CurrentPrimary: primary,
			})

			// Expect the XVol name to be recorded in the BranchingReplica
			// status
			envtestutil.RequireEventuallyTrue(t, func() bool {
				err := getK8SObject(ctx, replica.Name, replica)
				return err == nil && replica.Status.PrimaryXVolName == xvolName
			})
		})
	})
}

// createPVCAndXVol creates an XVol with a random name and a PVC with the
// given name that is bound to the volume the XVol backs, and returns the name
// of the XVol
func createPVCAndXVol(ctx context.Context, t *testing.T, pvcName string) string {
	t.Helper()

	// XVols are cluster-scoped, so the name must be unique across tests. The
	// PV that an XVol backs has the same name as the XVol.
	xvolName := "xvol-" + envtestutil.RandomString(10)

	// Construct the XVol
	xvol := &unstructured.Unstructured{}
	xvol.SetGroupVersionKind(xvolGVK)
	xvol.SetName(xvolName)
	err := unstructured.SetNestedField(xvol.Object, "1Gi", "spec", "size")
	require.NoError(t, err)

	// Create the XVol
	err = k8sClient.Create(ctx, xvol)
	require.NoError(t, err)

	// Construct a PVC that binds to the PV via spec.volumeName
	storageClass := "test-storage"
	pvc := &corev1.PersistentVolumeClaim{
		Name:      pvcName,
		Namespace: TestNamespace,
		Spec: corev1.PersistentVolumeClaimSpec{
			StorageClassName: &storageClass,
			VolumeName:       xvolName,
			AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				},
			},
		},
	}
	err = k8sClient.Create(ctx, pvc)
	require.NoError(t, err)

	return xvolName
}

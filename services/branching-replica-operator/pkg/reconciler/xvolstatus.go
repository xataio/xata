package reconciler

import (
	"context"
	"fmt"

	apiv1 "github.com/xataio/xata-cnpg/api/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"xata/services/branching-replica-operator/api/v1alpha1"
)

var xvolGVK = schema.GroupVersionKind{
	Group:   "xata.io",
	Version: "v1alpha1",
	Kind:    "Xvol",
}

// updateXVolStatus records the name of the XVol backing the replica's volume
// in the BranchingReplica's in-memory status
func (r *BranchingReplicaReconciler) updateXVolStatus(
	ctx context.Context,
	replica *v1alpha1.BranchingReplica,
) error {
	// Get the Cluster for the BranchingReplica
	cluster := &apiv1.Cluster{}
	err := r.Get(ctx, client.ObjectKeyFromObject(replica), cluster)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("get cluster: %w", err)
	}

	// The volume is only a usable clone source once the Cluster is healthy
	primary := cluster.Status.CurrentPrimary
	if cluster.Status.Phase != apiv1.PhaseHealthy || primary == "" {
		return nil
	}

	// Get the PVC of the primary instance, which CNPG names after the instance
	pvc := &corev1.PersistentVolumeClaim{}
	err = r.Get(ctx, client.ObjectKey{
		Name:      primary,
		Namespace: replica.Namespace,
	}, pvc)
	if err != nil {
		return fmt.Errorf("get PVC %q: %w", primary, err)
	}

	// Get the name of the PV to which the PVC is bound
	pvName := pvc.Spec.VolumeName
	if pvName == "" {
		return fmt.Errorf("PVC %q is not bound to a PV", primary)
	}

	// Check that the XVol exists. We have to use Unstructured here because the
	// XVol types are in the private xatastor repository.
	xvol := &unstructured.Unstructured{}
	xvol.SetGroupVersionKind(xvolGVK)
	if err := r.Get(ctx, client.ObjectKey{Name: pvName}, xvol); err != nil {
		return fmt.Errorf("get XVol %q: %w", pvName, err)
	}

	// The XVol exists, so record its name
	replica.Status.PrimaryXVolName = pvName

	return nil
}

package reconciler

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"xata/services/branching-replica-operator/api/v1alpha1"
	v1alpha1ac "xata/services/branching-replica-operator/applyconfiguration/api/v1alpha1"
)

// applyStatus applies BranchingReplica status using Server-Side Apply. A
// BranchingReplica's status is built up in-memory during reconciliation, and
// then applied to the API server once at the end of reconciliation
func (r *BranchingReplicaReconciler) applyStatus(ctx context.Context, replica *v1alpha1.BranchingReplica) error {
	status := v1alpha1ac.BranchingReplicaStatus().
		WithObservedGeneration(replica.Status.ObservedGeneration).
		WithLastError(replica.Status.LastError).
		WithConditions(conditionsAC(replica.Status.Conditions)...)

	if replica.Status.PrimaryXVolName != "" {
		status = status.WithPrimaryXVolName(replica.Status.PrimaryXVolName)
	}

	ac := v1alpha1ac.BranchingReplica(replica.Name, replica.Namespace).WithStatus(status)

	return r.Status().Apply(ctx, ac, client.FieldOwner(OperatorName), client.ForceOwnership)
}

// conditionsAC converts the given conditions to apply configurations
func conditionsAC(conditions []metav1.Condition) []*metav1ac.ConditionApplyConfiguration {
	acs := make([]*metav1ac.ConditionApplyConfiguration, 0, len(conditions))

	for _, cond := range conditions {
		acs = append(acs, metav1ac.Condition().
			WithType(cond.Type).
			WithStatus(cond.Status).
			WithReason(cond.Reason).
			WithMessage(cond.Message).
			WithObservedGeneration(cond.ObservedGeneration).
			WithLastTransitionTime(cond.LastTransitionTime))
	}
	return acs
}

// setStatusConditionFromError sets the BranchingReplica Ready condition to
// False in memory when err is non-nil, and leaves it unchanged otherwise
func setStatusConditionFromError(replica *v1alpha1.BranchingReplica, err error) {
	if err == nil {
		return
	}

	setReadyCondition(replica, metav1.ConditionFalse, v1alpha1.ReconciliationFailedReason)
}

// setStatusCondition sets the given condition on the BranchingReplica's
// in-memory conditions using meta.SetStatusCondition, which populates
// LastTransitionTime (a required field) and advances it only on an actual
// status transition
func setStatusCondition(replica *v1alpha1.BranchingReplica, conditionType string, status metav1.ConditionStatus, reason string) {
	meta.SetStatusCondition(&replica.Status.Conditions, metav1.Condition{
		Type:               conditionType,
		Status:             status,
		Reason:             reason,
		Message:            v1alpha1.BranchingReplicaConditionMessages[reason],
		ObservedGeneration: replica.Generation,
	})
}

// setReadyCondition sets the BranchingReplica Ready condition in memory with
// the given status and reason
func setReadyCondition(replica *v1alpha1.BranchingReplica, status metav1.ConditionStatus, reason string) {
	setStatusCondition(replica, v1alpha1.BranchingReplicaReadyConditionType, status, reason)
}

// errorMessage returns the error's message, or the empty string if err is nil
func errorMessage(err error) string {
	if err != nil {
		return err.Error()
	}
	return ""
}

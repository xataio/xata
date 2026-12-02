package v1alpha1

// Condition types for BranchingReplica `status.conditions` fields
const (
	BranchingReplicaReadyConditionType = "Ready"
)

// Reason strings for BranchingReplica conditions
const (
	// Reason strings for the `Ready` True condition
	ResourcesReadyReason = "ResourcesReady"

	// Reason strings for the `Ready` False condition
	ReconciliationFailedReason = "ReconciliationFailed"
	AwaitingXVolReason         = "AwaitingXVol"
)

// BranchingReplicaConditionMessages maps condition reasons to human-readable messages
var BranchingReplicaConditionMessages = map[string]string{
	ResourcesReadyReason:       "All resources created",
	AwaitingXVolReason:         "Waiting for Cluster XVol availability",
	ReconciliationFailedReason: "An error occurred during reconciliation",
}

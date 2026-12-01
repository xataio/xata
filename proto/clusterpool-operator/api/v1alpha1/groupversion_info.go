// +kubebuilder:object:generate=true
// +groupName=xata.io
package v1alpha1

import (
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/scheme"
)

var (
	GroupVersion = schema.GroupVersion{Group: "xata.io", Version: "v1alpha1"}

	SchemeBuilder = &scheme.Builder{GroupVersion: GroupVersion} //nolint:staticcheck // SA1019: scheme.Builder is deprecated in controller-runtime v0.24; moving to runtime.SchemeBuilder is a separate change.

	AddToScheme = SchemeBuilder.AddToScheme
)

package payload

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	workv1 "open-cluster-management.io/api/work/v1"
)

const ManifestDeleted = "Deleted"

type Manifest struct {
	Manifests       []workv1.Manifest             `json:"manifests"`
	DeleteOption    *workv1.DeleteOption          `json:"deleteOption,omitempty"`
	ManifestConfigs []workv1.ManifestConfigOption `json:"manifestConfigs,omitempty"`
}

type ManifestStatus struct {
	Conditions     []metav1.Condition         `json:"conditions,omitempty"`
	ResourceStatus []workv1.ManifestCondition `json:"resourceStatus,omitempty"`
}

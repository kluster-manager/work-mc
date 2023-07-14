package payload

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	workv1 "open-cluster-management.io/api/work/v1"
)

const ManifestDeleted = "Deleted"

type Manifest struct {
	ResourceID        string                        `json:"resourceID"`
	ResourceVersion   int64                         `json:"resourceVersion"`
	DeletionTimestamp *metav1.Time                  `json:"deletionTimestamp,omitempty"`
	Manifests         []workv1.Manifest             `json:"manifests"`
	DeleteOption      *workv1.DeleteOption          `json:"deleteOption,omitempty"`
	ManifestConfigs   []workv1.ManifestConfigOption `json:"manifestConfigs,omitempty"`
}

type ManifestStatus struct {
	ResourceID      string                     `json:"resourceID"`
	ResourceVersion int64                      `json:"resourceVersion"`
	Conditions      []metav1.Condition         `json:"conditions,omitempty"`
	ResourceStatus  []workv1.ManifestCondition `json:"resourceStatus,omitempty"`
}

type ManifestVersion struct {
	ResourceID      string `json:"resourceID"`
	ResourceVersion int64  `json:"resourceVersion"`
}

type ManifestStatusHash struct {
	ResourceID string `json:"resourceID"`
	StatusHash string `json:"statusHash"`
}

type ManifestVersionList struct {
	Versions []ManifestVersion `json:"resourceVersions"`
}

type ManifestStatusHashList struct {
	Hashes []ManifestStatusHash `json:"statusHashes"`
}

package payload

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

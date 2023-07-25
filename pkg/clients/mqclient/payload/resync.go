package payload

import (
	"encoding/json"
	"fmt"

	cloudevents "github.com/cloudevents/sdk-go/v2"
)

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

func DecodeSpecResyncRequest(evt *cloudevents.Event) (*ManifestVersionList, error) {
	versions := &ManifestVersionList{}
	data := evt.Data()
	if err := json.Unmarshal(data, versions); err != nil {
		return nil, fmt.Errorf("failed to unmarshal spec reync request payload %s, %v", string(data), err)
	}
	return versions, nil
}

func DecodeStatusResyncRequest(evt *cloudevents.Event) (*ManifestStatusHashList, error) {
	hashes := &ManifestStatusHashList{}
	data := evt.Data()
	if err := json.Unmarshal(data, hashes); err != nil {
		return nil, fmt.Errorf("failed to unmarshal status reync request payload %s, %v", string(data), err)
	}
	return hashes, nil
}

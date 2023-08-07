package payload

import (
	"encoding/json"
	"fmt"

	cloudevents "github.com/cloudevents/sdk-go/v2"
)

type ResourceVersion struct {
	ResourceID      string `json:"resourceID"`
	ResourceVersion int64  `json:"resourceVersion"`
}

type ResourceStatusHash struct {
	ResourceID string `json:"resourceID"`
	StatusHash string `json:"statusHash"`
}

type ResourceVersionList struct {
	Versions []ResourceVersion `json:"resourceVersions"`
}

type ResourceStatusHashList struct {
	Hashes []ResourceStatusHash `json:"statusHashes"`
}

func DecodeSpecResyncRequest(evt *cloudevents.Event) (*ResourceVersionList, error) {
	versions := &ResourceVersionList{}
	data := evt.Data()
	if err := json.Unmarshal(data, versions); err != nil {
		return nil, fmt.Errorf("failed to unmarshal spec resync request payload %s, %v", string(data), err)
	}
	return versions, nil
}

func DecodeStatusResyncRequest(evt *cloudevents.Event) (*ResourceStatusHashList, error) {
	hashes := &ResourceStatusHashList{}
	data := evt.Data()
	if err := json.Unmarshal(data, hashes); err != nil {
		return nil, fmt.Errorf("failed to unmarshal status resync request payload %s, %v", string(data), err)
	}
	return hashes, nil
}

package mqclient

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	"open-cluster-management.io/work/pkg/clients/mqclient/payload"
)

func ParseResourceVersion(resourceVersion string) (int64, error) {
	resourceVersionInt, err := strconv.ParseInt(resourceVersion, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("failed to parse resourceVersion %s to int64. %v", resourceVersion, err)
	}
	return resourceVersionInt, nil
}

func DecodeSpecResyncRequest(evt *cloudevents.Event) (*payload.ManifestVersionList, error) {
	versions := &payload.ManifestVersionList{}
	data := evt.Data()
	if err := json.Unmarshal(data, versions); err != nil {
		return nil, fmt.Errorf("failed to unmarshal spec reync request payload %s, %v", string(data), err)
	}
	return versions, nil
}

func DecodeStatusResyncRequest(evt *cloudevents.Event) (*payload.ManifestStatusHashList, error) {
	hashes := &payload.ManifestStatusHashList{}
	data := evt.Data()
	if err := json.Unmarshal(data, hashes); err != nil {
		return nil, fmt.Errorf("failed to unmarshal status reync request payload %s, %v", string(data), err)
	}
	return hashes, nil
}

func FindResourceVersion(id string, versions []payload.ManifestVersion) int64 {
	for _, version := range versions {
		if id == version.ResourceID {
			return version.ResourceVersion
		}
	}

	return 0
}

func FindStatusHash(id string, hashes []payload.ManifestStatusHash) (string, bool) {
	for _, hash := range hashes {
		if id == hash.ResourceID {
			return hash.StatusHash, true
		}
	}

	return "", false
}

func SplitSource(source string) (sourceType, clusterName, resourceType string) {
	parts := strings.Split(source, "/")
	if len(parts) != 3 {
		return sourceType, clusterName, resourceType
	}

	if parts[0] == "resync" {
		return parts[0], parts[1], fmt.Sprintf("%s%s", parts[0], parts[2])
	}

	return parts[0], parts[1], parts[2]
}

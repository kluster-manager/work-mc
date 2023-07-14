package encoder

import (
	"encoding/json"
	"fmt"
	"strconv"

	workv1 "open-cluster-management.io/api/work/v1"

	"open-cluster-management.io/work/pkg/clients/mqclients/payload"
)

type Encoder interface {
	EncodeSpec(*workv1.ManifestWork) ([]byte, error)
	EncodeStatus(*workv1.ManifestWork) ([]byte, error)
	EncodeSpecResyncRequest(*payload.ManifestVersionList) ([]byte, error)
	EncodeStatusResyncRequest(*payload.ManifestStatusHashList) ([]byte, error)
}

type MQTTEncoder struct {
	clusterName string
}

func NewMQTTEncoder(clusterName string) *MQTTEncoder {
	return &MQTTEncoder{
		clusterName: clusterName,
	}
}

func (e *MQTTEncoder) EncodeSpec(work *workv1.ManifestWork) ([]byte, error) {
	resourceVersion, err := strconv.ParseInt(work.ResourceVersion, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("failed to parse resource version, %v", err)
	}

	if !work.DeletionTimestamp.IsZero() {
		manifestPayload := &payload.Manifest{
			ResourceID:        string(work.UID),
			ResourceVersion:   resourceVersion,
			DeletionTimestamp: work.DeletionTimestamp,
		}

		return json.Marshal(manifestPayload)
	}

	manifestPayload := &payload.Manifest{
		ResourceID:      string(work.UID),
		ResourceVersion: resourceVersion,
		Manifests:       work.Spec.Workload.Manifests,
		DeleteOption:    work.Spec.DeleteOption,
		ManifestConfigs: work.Spec.ManifestConfigs,
	}

	return json.Marshal(manifestPayload)
}

func (e *MQTTEncoder) EncodeStatus(work *workv1.ManifestWork) ([]byte, error) {
	resourceVersion, err := strconv.ParseInt(work.ResourceVersion, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("failed to parse resource version, %v", err)
	}

	status := &payload.ManifestStatus{
		ResourceID:      string(work.UID),
		ResourceVersion: resourceVersion,
		Conditions:      work.Status.Conditions,
		ResourceStatus:  work.Status.ResourceStatus.Manifests,
	}

	return json.Marshal(status)
}

func (e *MQTTEncoder) EncodeSpecResyncRequest(versions *payload.ManifestVersionList) ([]byte, error) {
	return json.Marshal(versions)
}

func (e *MQTTEncoder) EncodeStatusResyncRequest(hashes *payload.ManifestStatusHashList) ([]byte, error) {
	return json.Marshal(hashes)
}

package decoder

import (
	"encoding/json"
	"fmt"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclients/payload"
)

type Decoder interface {
	DecodeSpec(data []byte) (*workv1.ManifestWork, error)
	DecodeStatus(data []byte) (*workv1.ManifestWork, error)
	DecodeSpecResyncRequest(data []byte) (*payload.ManifestVersionList, error)
	DecodeStatusResyncRequest(data []byte) (*payload.ManifestStatusHashList, error)
}

type MQTTDecoder struct {
	clusterName string
	restMapper  meta.RESTMapper
}

func NewMQTTDecoder(clusterName string, restMapper meta.RESTMapper) *MQTTDecoder {
	return &MQTTDecoder{
		clusterName: clusterName,
		restMapper:  restMapper,
	}
}

func (d *MQTTDecoder) DecodeSpec(data []byte) (*workv1.ManifestWork, error) {
	manifest := payload.Manifest{}
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("failed to unmarshal spec payload %s, %v", string(data), err)
	}

	work := &workv1.ManifestWork{
		TypeMeta: metav1.TypeMeta{},
		ObjectMeta: metav1.ObjectMeta{
			Name:            manifest.ResourceID,
			Namespace:       d.clusterName,
			UID:             types.UID(manifest.ResourceID),
			ResourceVersion: fmt.Sprintf("%d", manifest.ResourceVersion),
			Generation:      manifest.ResourceVersion,
		},
	}

	if manifest.DeletionTimestamp != nil {
		work.DeletionTimestamp = manifest.DeletionTimestamp
		return work, nil
	}

	work.Spec = workv1.ManifestWorkSpec{
		Workload: workv1.ManifestsTemplate{
			Manifests: manifest.Manifests,
		},
		DeleteOption:    manifest.DeleteOption,
		ManifestConfigs: manifest.ManifestConfigs,
	}

	return work, nil
}

func (d *MQTTDecoder) DecodeStatus(data []byte) (*workv1.ManifestWork, error) {
	manifestStatus := payload.ManifestStatus{}
	if err := json.Unmarshal(data, &manifestStatus); err != nil {
		return nil, fmt.Errorf("failed to unmarshal status payload %s, %v", string(data), err)
	}

	work := &workv1.ManifestWork{
		TypeMeta: metav1.TypeMeta{},
		ObjectMeta: metav1.ObjectMeta{
			UID:             types.UID(manifestStatus.ResourceID),
			ResourceVersion: fmt.Sprintf("%d", manifestStatus.ResourceVersion),
			Generation:      manifestStatus.ResourceVersion,
		},
		Status: workv1.ManifestWorkStatus{
			Conditions: manifestStatus.Conditions,
			ResourceStatus: workv1.ManifestResourceStatus{
				Manifests: manifestStatus.ResourceStatus,
			},
		},
	}

	return work, nil
}

func (d *MQTTDecoder) DecodeSpecResyncRequest(data []byte) (*payload.ManifestVersionList, error) {
	versions := &payload.ManifestVersionList{}
	if err := json.Unmarshal(data, versions); err != nil {
		return nil, fmt.Errorf("failed to unmarshal spec reync request payload %s, %v", string(data), err)
	}
	return versions, nil
}

func (d *MQTTDecoder) DecodeStatusResyncRequest(data []byte) (*payload.ManifestStatusHashList, error) {
	hashes := &payload.ManifestStatusHashList{}
	if err := json.Unmarshal(data, hashes); err != nil {
		return nil, fmt.Errorf("failed to unmarshal status reync request payload %s, %v", string(data), err)
	}
	return hashes, nil
}

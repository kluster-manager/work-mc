package decoder

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclients/payload"
)

type Decoder interface {
	DecodeSpec(*cloudevents.Event) (*workv1.ManifestWork, error)
	DecodeStatus(*cloudevents.Event) (*workv1.ManifestWork, error)
	DecodeSpecResyncRequest(*cloudevents.Event) (*payload.ManifestVersionList, error)
	DecodeStatusResyncRequest(*cloudevents.Event) (*payload.ManifestStatusHashList, error)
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

func (d *MQTTDecoder) DecodeSpec(evt *cloudevents.Event) (*workv1.ManifestWork, error) {
	resourceID, err := evt.Context.GetExtension("resourceID")
	if err != nil {
		return nil, fmt.Errorf("failed to get resourceID extension: %v", err)
	}

	resourceIDStr, ok := resourceID.(string)
	if !ok {
		return nil, fmt.Errorf("failed to convert resourceID - %v to string", resourceID)
	}

	resourceVersion, err := evt.Context.GetExtension("resourceVersion")
	if err != nil {
		return nil, fmt.Errorf("failed to get resourceVersion extension: %v", err)
	}

	resourceVersionStr, ok := resourceVersion.(string)
	if !ok {
		return nil, fmt.Errorf("failed to convert resourceVersion - %v to string", resourceVersion)
	}

	resourceVersionInt, err := strconv.ParseInt(resourceVersionStr, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("failed to convert resourceVersion - %v to int64", resourceVersion)
	}

	work := &workv1.ManifestWork{
		TypeMeta: metav1.TypeMeta{},
		ObjectMeta: metav1.ObjectMeta{
			Name:            resourceIDStr,
			Namespace:       d.clusterName,
			UID:             types.UID(resourceIDStr),
			ResourceVersion: resourceVersionStr,
			Generation:      resourceVersionInt,
		},
	}

	deletionTimestamp, err := evt.Context.GetExtension("deletionTimestamp")
	if err == nil {
		deletionTimestampStr, ok := deletionTimestamp.(string)
		if !ok {
			return nil, fmt.Errorf("failed to convert deletionTimestamp - %v to time.Time", deletionTimestamp)
		}
		deletionTimestampVal, err := time.Parse(time.RFC3339, deletionTimestampStr)
		if err != nil {
			return nil, fmt.Errorf("failed to parse deletionTimestamp - %v to time.Time", deletionTimestamp)
		}
		work.DeletionTimestamp = &metav1.Time{Time: deletionTimestampVal}
		return work, nil
	}

	data := evt.Data()
	manifests := payload.Manifest{}
	if err := json.Unmarshal(data, &manifests); err != nil {
		return nil, fmt.Errorf("failed to unmarshal event data %s, %v", string(data), err)
	}

	work.Spec = workv1.ManifestWorkSpec{
		Workload: workv1.ManifestsTemplate{
			Manifests: manifests.Manifests,
		},
		DeleteOption:    manifests.DeleteOption,
		ManifestConfigs: manifests.ManifestConfigs,
	}

	return work, nil
}

func (d *MQTTDecoder) DecodeStatus(evt *cloudevents.Event) (*workv1.ManifestWork, error) {
	resourceID, err := evt.Context.GetExtension("resourceID")
	if err != nil {
		return nil, fmt.Errorf("failed to get resourceID extension: %v", err)
	}

	resourceIDStr, ok := resourceID.(string)
	if !ok {
		return nil, fmt.Errorf("failed to convert resourceID - %v to string", resourceID)
	}

	resourceVersion, err := evt.Context.GetExtension("resourceVersion")
	if err != nil {
		return nil, fmt.Errorf("failed to get resourceVersion extension: %v", err)
	}

	resourceVersionStr, ok := resourceVersion.(string)
	if !ok {
		return nil, fmt.Errorf("failed to convert resourceVersion - %v to string", resourceVersion)
	}

	resourceVersionInt, err := strconv.ParseInt(resourceVersionStr, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("failed to convert resourceVersion - %v to int64", resourceVersion)
	}

	data := evt.Data()
	manifestStatus := payload.ManifestStatus{}
	if err := json.Unmarshal(data, &manifestStatus); err != nil {
		return nil, fmt.Errorf("failed to unmarshal event data %s, %v", string(data), err)
	}

	work := &workv1.ManifestWork{
		TypeMeta: metav1.TypeMeta{},
		ObjectMeta: metav1.ObjectMeta{
			UID:             types.UID(resourceIDStr),
			ResourceVersion: resourceVersionStr,
			Generation:      resourceVersionInt,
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

func (d *MQTTDecoder) DecodeSpecResyncRequest(evt *cloudevents.Event) (*payload.ManifestVersionList, error) {
	versions := &payload.ManifestVersionList{}
	data := evt.Data()
	if err := json.Unmarshal(data, versions); err != nil {
		return nil, fmt.Errorf("failed to unmarshal spec reync request payload %s, %v", string(data), err)
	}
	return versions, nil
}

func (d *MQTTDecoder) DecodeStatusResyncRequest(evt *cloudevents.Event) (*payload.ManifestStatusHashList, error) {
	hashes := &payload.ManifestStatusHashList{}
	data := evt.Data()
	if err := json.Unmarshal(data, hashes); err != nil {
		return nil, fmt.Errorf("failed to unmarshal status reync request payload %s, %v", string(data), err)
	}
	return hashes, nil
}

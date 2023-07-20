package encoder

import (
	"fmt"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/google/uuid"

	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclient"
	"open-cluster-management.io/work/pkg/clients/workclient/payload"
)

type ManifestWorkEncoder struct{}

var _ mqclient.Encoder[*workv1.ManifestWork] = &ManifestWorkEncoder{}

func NewManifestWorkEncoder() *ManifestWorkEncoder {
	return &ManifestWorkEncoder{}
}

func (d *ManifestWorkEncoder) EncodeManifest(eventType, source string, work *workv1.ManifestWork) (*cloudevents.Event, error) {
	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String())
	evt.SetSource(source)
	evt.SetType(eventType)
	evt.SetTime(time.Now())
	evt.SetDataContentType("application/json")

	evt.SetExtension("resourceID", string(work.UID))
	evt.SetExtension("resourceVersion", work.ResourceVersion)

	if !work.DeletionTimestamp.IsZero() {
		evt.SetExtension("deletionTimestamp", work.DeletionTimestamp.Time)
		return &evt, nil
	}

	manifests := &payload.Manifest{
		Manifests:       work.Spec.Workload.Manifests,
		DeleteOption:    work.Spec.DeleteOption,
		ManifestConfigs: work.Spec.ManifestConfigs,
	}

	if err := evt.SetData(cloudevents.ApplicationJSON, manifests); err != nil {
		return nil, fmt.Errorf("failed to encode manifests to cloud event: %v", err)
	}

	return &evt, nil
}

func (d *ManifestWorkEncoder) EncodeManifestStatus(eventType, source string, work *workv1.ManifestWork) (*cloudevents.Event, error) {
	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String())
	evt.SetSource(source)
	evt.SetType(eventType)
	evt.SetTime(time.Now())
	evt.SetDataContentType("application/json")

	evt.SetExtension("resourceID", string(work.UID))
	evt.SetExtension("resourceVersion", work.ResourceVersion)

	manifestsStatus := &payload.ManifestStatus{
		Conditions:     work.Status.Conditions,
		ResourceStatus: work.Status.ResourceStatus.Manifests,
	}

	if err := evt.SetData(cloudevents.ApplicationJSON, manifestsStatus); err != nil {
		return nil, fmt.Errorf("failed to encode manifests status to cloud event: %v", err)
	}

	return &evt, nil
}

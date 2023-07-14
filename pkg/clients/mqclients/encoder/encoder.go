package encoder

import (
	"fmt"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/google/uuid"

	workv1 "open-cluster-management.io/api/work/v1"

	"open-cluster-management.io/work/pkg/clients/mqclients/payload"
)

type Encoder interface {
	EncodeSpec(*workv1.ManifestWork) (*cloudevents.Event, error)
	EncodeStatus(*workv1.ManifestWork) (*cloudevents.Event, error)
}

type MQTTEncoder struct {
	clusterName string
}

func NewMQTTEncoder(clusterName string) *MQTTEncoder {
	return &MQTTEncoder{
		clusterName: clusterName,
	}
}

func (e *MQTTEncoder) EncodeSpec(work *workv1.ManifestWork) (*cloudevents.Event, error) {
	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String())
	evt.SetTime(time.Now())
	evt.SetDataContentType("application/json")
	evt.SetType("io.open-cluster-management.v1.manifestwork.spec.created")
	evt.SetSource("manifestworkreplicaset-controller")
	evt.SetExtension("resourceID", string(work.UID))
	evt.SetExtension("resourceVersion", work.ResourceVersion)

	if !work.DeletionTimestamp.IsZero() {
		evt.SetExtension("deletionTimestamp", work.DeletionTimestamp.Time)
	} else {
		manifests := &payload.Manifest{
			Manifests:       work.Spec.Workload.Manifests,
			DeleteOption:    work.Spec.DeleteOption,
			ManifestConfigs: work.Spec.ManifestConfigs,
		}
		if err := evt.SetData(cloudevents.ApplicationJSON, manifests); err != nil {
			return nil, fmt.Errorf("failed to set manifests to cloud event: %v", err)
		}
	}

	return &evt, nil
}

func (e *MQTTEncoder) EncodeStatus(work *workv1.ManifestWork) (*cloudevents.Event, error) {
	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String())
	evt.SetTime(time.Now())
	evt.SetDataContentType("application/json")
	evt.SetType("io.open-cluster-management.v1.manifestwork.status.updated")
	evt.SetSource(e.clusterName)
	evt.SetExtension("resourceID", string(work.UID))
	evt.SetExtension("resourceVersion", work.ResourceVersion)

	manifestsStatus := &payload.ManifestStatus{
		Conditions:     work.Status.Conditions,
		ResourceStatus: work.Status.ResourceStatus.Manifests,
	}

	if err := evt.SetData(cloudevents.ApplicationJSON, manifestsStatus); err != nil {
		return nil, fmt.Errorf("failed to set manifests status to cloud event: %v", err)
	}

	return &evt, nil
}

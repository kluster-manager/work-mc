package encoder

import (
	"encoding/json"
	"fmt"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/google/uuid"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclient"
	"open-cluster-management.io/work/pkg/clients/workclient/payload"
)

type ManifestBundleEncoder struct{}

var _ mqclient.Encoder[*workv1.ManifestWork] = &ManifestBundleEncoder{}

func NewManifestBundleEncoder() *ManifestBundleEncoder {
	return &ManifestBundleEncoder{}
}

func (d *ManifestBundleEncoder) EncodeSpec(eventType, source string, work *workv1.ManifestWork) (*cloudevents.Event, error) {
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

func (d *ManifestBundleEncoder) EncodeStatus(eventType, source string, work *workv1.ManifestWork) (*cloudevents.Event, error) {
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

type ManifestEncoder struct{}

var _ mqclient.Encoder[*workv1.ManifestWork] = &ManifestEncoder{}

func NewManifestEncoder() *ManifestEncoder {
	return &ManifestEncoder{}
}

func (d *ManifestEncoder) EncodeSpec(eventType, source string, work *workv1.ManifestWork) (*cloudevents.Event, error) {
	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String())
	evt.SetSource(source)
	evt.SetType(eventType)
	evt.SetTime(time.Now())
	evt.SetDataContentType("application/json")
	evt.SetExtension("resourceID", string(work.UID))
	evt.SetExtension("resourceVersion", work.ResourceVersion)

	evt.SetID(uuid.New().String())
	evt.SetSource(source)
	evt.SetType(eventType)
	evt.SetTime(time.Now())
	evt.SetDataContentType("application/json")

	evt.SetExtension("resourceID", string(work.UID))
	evt.SetExtension("resourceVersion", work.ResourceVersion)

	if !work.GetDeletionTimestamp().IsZero() {
		evt.SetExtension("deletionTimestamp", work.GetDeletionTimestamp().Time)
		return &evt, nil
	}

	manifest := work.Spec.Workload.Manifests[0]
	unsObj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&manifest)
	if err != nil {
		return nil, fmt.Errorf("failed to convert manifest to unstructured object: %v", err)
	}

	resourcePayload := &payload.Resource{
		Manifest: &unstructured.Unstructured{Object: unsObj},
	}

	resourcePayloadJSON, err := json.Marshal(resourcePayload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal resource payload: %v", err)
	}
	if err := evt.SetData(cloudevents.ApplicationJSON, resourcePayloadJSON); err != nil {
		return nil, fmt.Errorf("failed to encode resource to cloud event: %v", err)
	}

	return &evt, nil
}

func (d *ManifestEncoder) EncodeStatus(eventType, source string, work *workv1.ManifestWork) (*cloudevents.Event, error) {
	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String())
	evt.SetSource(source)
	evt.SetType(eventType)
	evt.SetTime(time.Now())
	evt.SetDataContentType("application/json")

	evt.SetExtension("resourceID", string(work.UID))
	evt.SetExtension("resourceVersion", work.ResourceVersion)

	resourceStatusPayload := &payload.ResourceStatus{
		ReconcileStatus: payload.ReconcileStatus{
			Conditions: work.Status.Conditions,
		},
	}

	manifest := work.Spec.Workload.Manifests[0]
	unsObj, err := runtime.DefaultUnstructuredConverter.ToUnstructured(&manifest)
	if err != nil {
		return nil, fmt.Errorf("failed to convert manifest to unstructured object: %v", err)
	}
	uns := &unstructured.Unstructured{Object: unsObj}

	for _, manifestStatus := range work.Status.ResourceStatus.Manifests {
		if manifestStatus.ResourceMeta.Name == uns.GetName() &&
			manifestStatus.ResourceMeta.Namespace == uns.GetNamespace() &&
			manifestStatus.ResourceMeta.Kind == uns.GroupVersionKind().Kind &&
			manifestStatus.ResourceMeta.Group == uns.GroupVersionKind().Group &&
			manifestStatus.ResourceMeta.Version == uns.GroupVersionKind().Version {
			for _, v := range manifestStatus.StatusFeedbacks.Values {
				if v.Name == "status" && v.Value.Type == workv1.JsonRaw {
					rawStatus := v.Value.JsonRaw
					resourceStatusPayload.ResourceMeta = manifestStatus.ResourceMeta
					resourceStatusPayload.ContentStatus = &runtime.RawExtension{
						Raw: []byte(*rawStatus),
					}
					break
				}
			}
			break
		}
	}

	resourceStatusPayloadJSON, err := json.Marshal(resourceStatusPayload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal resource status payload: %v", err)
	}

	if err := evt.SetData(cloudevents.ApplicationJSON, resourceStatusPayloadJSON); err != nil {
		return nil, fmt.Errorf("failed to encode resource status to cloud event: %v", err)
	}

	return &evt, nil
}

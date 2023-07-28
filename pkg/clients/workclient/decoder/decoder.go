package decoder

import (
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"

	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclient"
	"open-cluster-management.io/work/pkg/clients/workclient/payload"
	"open-cluster-management.io/work/pkg/helper"
	"open-cluster-management.io/work/pkg/webhook/common"
)

const (
	WorkOriginalEventTypeAnnotationKey   = "io.open-cluster-management.work/work-cloud-event-type"
	WorkOriginalEventSourceAnnotationKey = "io.open-cluster-management.work/work-cloud-event-source"
)

type ManifestBundleDecoder struct {
	clusterName string
	restMapper  meta.RESTMapper
}

var _ mqclient.Decoder[*workv1.ManifestWork] = &ManifestBundleDecoder{}

func NewManifestBundleDecoder(restMapper meta.RESTMapper) *ManifestBundleDecoder {
	return &ManifestBundleDecoder{restMapper: restMapper}
}

func (d *ManifestBundleDecoder) WithClusterName(clusterName string) *ManifestBundleDecoder {
	d.clusterName = clusterName
	return d
}

func (d *ManifestBundleDecoder) DecodeSpec(evt *cloudevents.Event) (*workv1.ManifestWork, error) {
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

	eventType, err := mqclient.ParseCloudEventType(evt.Type())
	if err != nil {
		return nil, fmt.Errorf("failed to parse cloud event type %s, %v", evt.Type(), err)
	}

	work := &workv1.ManifestWork{
		TypeMeta: metav1.TypeMeta{},
		ObjectMeta: metav1.ObjectMeta{
			Name:            resourceIDStr,
			Namespace:       d.clusterName,
			UID:             types.UID(resourceIDStr),
			ResourceVersion: resourceVersionStr,
			Generation:      resourceVersionInt,
			Annotations: map[string]string{
				WorkOriginalEventTypeAnnotationKey:   eventType.GroupVersionResource.String(),
				WorkOriginalEventSourceAnnotationKey: evt.Source(),
			},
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

	// validate the manifests
	if len(work.Spec.Workload.Manifests) == 0 {
		return nil, fmt.Errorf("manifests should not be empty")
	}
	if err := common.ManifestValidator.ValidateManifests(work.Spec.Workload.Manifests); err != nil {
		return nil, fmt.Errorf("failed to validate manifests %v, %v", work.Spec.Workload.Manifests, err)
	}

	return work, nil
}

func (d *ManifestBundleDecoder) DecodeStatus(evt *cloudevents.Event) (*workv1.ManifestWork, error) {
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

type ManifestDecoder struct {
	clusterName string
	restMapper  meta.RESTMapper
}

var _ mqclient.Decoder[*workv1.ManifestWork] = &ManifestDecoder{}

func NewManifestDecoder(restMapper meta.RESTMapper) *ManifestDecoder {
	return &ManifestDecoder{restMapper: restMapper}
}

func (d *ManifestDecoder) WithClusterName(clusterName string) *ManifestDecoder {
	d.clusterName = clusterName
	return d
}

func (d *ManifestDecoder) DecodeSpec(evt *cloudevents.Event) (*workv1.ManifestWork, error) {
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

	eventType, err := mqclient.ParseCloudEventType(evt.Type())
	if err != nil {
		return nil, fmt.Errorf("failed to parse cloud event type %s, %v", evt.Type(), err)
	}

	work := &workv1.ManifestWork{
		TypeMeta: metav1.TypeMeta{},
		ObjectMeta: metav1.ObjectMeta{
			Name:            resourceIDStr,
			Namespace:       d.clusterName,
			UID:             types.UID(resourceIDStr),
			ResourceVersion: resourceVersionStr,
			Generation:      resourceVersionInt,
			Annotations: map[string]string{
				WorkOriginalEventTypeAnnotationKey:   eventType.GroupVersionResource.String(),
				WorkOriginalEventSourceAnnotationKey: evt.Source(),
			},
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
	resourcePayload := payload.Resource{}
	if err := json.Unmarshal(data, &resourcePayload); err != nil {
		return nil, fmt.Errorf("failed to unmarshal event data as resource: %v", err)
	}

	unsObj := resourcePayload.Manifest
	unsObjBytes, err := unsObj.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("failed to marshal unstructured object %v, %v", unsObj, err)
	}
	rawObj := runtime.RawExtension{Object: unsObj}
	if err := json.Unmarshal(unsObjBytes, &rawObj); err != nil {
		return nil, fmt.Errorf("failed to unmarshal unstructured object %v, %v", unsObj, err)
	}

	_, gvr, err := helper.BuildResourceMeta(0, unsObj, d.restMapper)
	if err != nil {
		return nil, fmt.Errorf("failed to get manifest GVR from payload %s, %v", string(data), err)
	}

	work.Spec = workv1.ManifestWorkSpec{
		Workload: workv1.ManifestsTemplate{
			Manifests: []workv1.Manifest{
				{
					RawExtension: rawObj,
				},
			},
		},
		DeleteOption: &workv1.DeleteOption{
			PropagationPolicy: workv1.DeletePropagationPolicyTypeForeground,
		},
		ManifestConfigs: []workv1.ManifestConfigOption{
			{
				ResourceIdentifier: workv1.ResourceIdentifier{
					Group:     gvr.Group,
					Resource:  gvr.Resource,
					Name:      unsObj.GetName(),
					Namespace: unsObj.GetNamespace(),
				},
				FeedbackRules: []workv1.FeedbackRule{
					{
						Type: workv1.JSONPathsType,
						JsonPaths: []workv1.JsonPath{
							{
								Name: "status",
								Path: ".status",
							},
						},
					},
				},
				UpdateStrategy: &workv1.UpdateStrategy{
					Type: workv1.UpdateStrategyTypeUpdate,
				},
			},
		},
	}

	// validate the manifests
	if len(work.Spec.Workload.Manifests) == 0 {
		return nil, fmt.Errorf("manifests should not be empty")
	}
	if err := common.ManifestValidator.ValidateManifests(work.Spec.Workload.Manifests); err != nil {
		return nil, fmt.Errorf("failed to validate manifests %v, %v", work.Spec.Workload.Manifests, err)
	}

	return work, nil
}

func (d *ManifestDecoder) DecodeStatus(evt *cloudevents.Event) (*workv1.ManifestWork, error) {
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
			UID:             types.UID(resourceIDStr),
			ResourceVersion: resourceVersionStr,
			Generation:      resourceVersionInt,
		},
	}

	data := evt.Data()
	resourceStatusPayload := payload.ResourceStatus{}
	if err := json.Unmarshal(data, &resourceStatusPayload); err != nil {
		return nil, fmt.Errorf("failed to unmarshal event data as resource status: %v", err)
	}

	work.Status = workv1.ManifestWorkStatus{
		Conditions: resourceStatusPayload.ReconcileStatus.Conditions,
		ResourceStatus: workv1.ManifestResourceStatus{
			Manifests: []workv1.ManifestCondition{
				{
					ResourceMeta: resourceStatusPayload.ResourceMeta,
				},
			},
		},
	}

	if resourceStatusPayload.ContentStatus != nil {
		statusStr := string(resourceStatusPayload.ContentStatus.Raw)
		statusFeedbacks := workv1.StatusFeedbackResult{
			Values: []workv1.FeedbackValue{
				{
					Name: "status",
					Value: workv1.FieldValue{
						Type:    workv1.JsonRaw,
						JsonRaw: &statusStr,
					},
				},
			},
		}
		work.Status.ResourceStatus.Manifests[0].StatusFeedbacks = statusFeedbacks
	}

	return work, nil
}

package cloudevent

import (
	"context"
	"fmt"
	"strconv"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/google/uuid"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"open-cluster-management.io/work/pkg/clients/cloudevent/eventtype"
	"open-cluster-management.io/work/pkg/clients/cloudevent/payload"
	"open-cluster-management.io/work/pkg/clients/cloudevent/protocol"
)

type CloudEventSourceClient[T ResourceObject] struct {
	contextGetter    protocol.ContextGetter
	subClient        cloudevents.Client
	pubClient        cloudevents.Client
	lister           Lister[T]
	codecs           map[eventtype.GroupVersionResource]Codec[T]
	statusHashGetter StatusHashGetter[T]
	source           string
}

func NewCloudEventSourceClient[T ResourceObject](
	contextGetter protocol.ContextGetter,
	subClient, pubClient cloudevents.Client,
	lister Lister[T],
	statusHashGetter StatusHashGetter[T],
	source string,
) *CloudEventSourceClient[T] {
	return &CloudEventSourceClient[T]{
		contextGetter:    contextGetter,
		subClient:        subClient,
		pubClient:        pubClient,
		lister:           lister,
		codecs:           make(map[eventtype.GroupVersionResource]Codec[T]),
		statusHashGetter: statusHashGetter,
		source:           source,
	}
}

func (c *CloudEventSourceClient[T]) WithCodec(gvr eventtype.GroupVersionResource, codec Codec[T]) {
	c.codecs[gvr] = codec
}

// source request to sync resource status from agents
func (c *CloudEventSourceClient[T]) Resync(ctx context.Context, eventType eventtype.CloudEventType) error {
	if eventType.SubResource != eventtype.SubResourceStatus {
		return fmt.Errorf("unsupported event type %s", eventType)
	}

	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String())
	evt.SetType(eventType.String())
	evt.SetTime(time.Now())
	evt.SetSource(c.source)
	c.contextGetter.SetProtocolExtension(ctx, c.source, ClusterAll, &evt)

	// list objects from all clusters with current source
	objs, err := c.lister.List(c.source, ClusterAll)
	if err != nil {
		return err
	}

	hashes := &payload.ResourceStatusHashList{Hashes: make([]payload.ResourceStatusHash, 0, len(objs))}
	for i, obj := range objs {
		statusHash, err := c.statusHashGetter.Get(obj)
		if err != nil {
			return err
		}

		hashes.Hashes[i] = payload.ResourceStatusHash{
			ResourceID: string(obj.GetUID()),
			StatusHash: statusHash,
		}
	}

	if err := evt.SetData(cloudevents.ApplicationJSON, hashes); err != nil {
		return fmt.Errorf("failed to set data to cloud event: %v", err)
	}

	if result := c.pubClient.Send(ctx, evt); cloudevents.IsUndelivered(result) {
		return fmt.Errorf("failed to send: %v", result)
	}

	klog.Infof("Sent resync request:\n%s", evt)
	return nil
}

// source send resource spec to one agent
func (c *CloudEventSourceClient[T]) Publish(ctx context.Context, eventType eventtype.CloudEventType, obj T) error {
	codec, ok := c.codecs[eventType.GroupVersionResource]
	if !ok {
		return fmt.Errorf("failed to find the encoder for event type %s", eventType)
	}

	if eventType.SubResource != eventtype.SubResourceSpec {
		return fmt.Errorf("unsupported event eventType %s", eventType)
	}

	evt, err := codec.Encode(c.source, eventType, obj)
	if err != nil {
		return err
	}

	if result := c.pubClient.Send(ctx, *evt); cloudevents.IsUndelivered(result) {
		return fmt.Errorf("failed to send event %s, %v", evt, result)
	}

	klog.Infof("Sent event:\n%s", evt)
	return nil
}

// source response the agent spec resync request
// source receive resource status from agents
func (c *CloudEventSourceClient[T]) Subscribe(ctx context.Context, handlers ...ResourceHandler[T]) error {
	if err := c.subClient.StartReceiver(ctx, func(ctx context.Context, evt cloudevents.Event) {
		klog.Infof("Received event:\n%s", evt)
		eventType, err := eventtype.ParseCloudEventType(evt.Type())
		if err != nil {
			klog.Errorf("failed to parse cloud event type, %v", err)
			return
		}

		if eventType.Action == eventtype.ResyncRequestAction && eventType.SubResource == eventtype.SubResourceSpec {
			if err := c.resyncSpecs(ctx, eventType.GroupVersionResource, &evt); err != nil {
				klog.Errorf("failed to resync manifests, %v", err)
			}

			return
		}

		decoder, ok := c.codecs[eventType.GroupVersionResource]
		if !ok {
			klog.Warningf("failed to find the decoder for event type %s, ignore", eventType)
			return
		}

		if eventType.SubResource != eventtype.SubResourceStatus {
			klog.Warningf("unsupported event type %s, ignore", eventType)
			return
		}

		clusterName, err := evt.Context.GetExtension("clustername")
		if err != nil {
			klog.Errorf("failed to find cluster name, %v", err)
			return
		}

		obj, err := decoder.Decode(&evt)
		if err != nil {
			klog.Errorf("failed to decode status, %v", err)
			return
		}

		event, err := c.generateStatusEvent(evt.Context.GetSource(), fmt.Sprintf("%s", clusterName), obj)
		if err != nil {
			klog.Errorf("failed to generate status event, %v", err)
			return
		}

		if event != nil {
			for _, handler := range handlers {
				handler(event.Type, event.Object)
			}
		}
	}); err != nil {
		return err
	}

	return nil
}

func (c *CloudEventSourceClient[T]) resyncSpecs(
	ctx context.Context, gvr eventtype.GroupVersionResource, evt *cloudevents.Event) error {
	resourceVersions, err := payload.DecodeSpecResyncRequest(evt)
	if err != nil {
		return err
	}

	eventType := eventtype.CloudEventType{
		GroupVersionResource: gvr,
		SubResource:          eventtype.SubResourceSpec,
		Action:               eventtype.ResyncResponseAction,
	}

	clusterName, err := evt.Context.GetExtension("clustername")
	if err != nil {
		return err
	}

	objs, err := c.lister.List(evt.Context.GetSource(), fmt.Sprintf("%s", clusterName))
	if err != nil {
		return err
	}

	cloudeventCtx := c.contextGetter.ResyncRespContext(ctx, c.source, ClusterAll, evt)
	for _, obj := range objs {
		lastResourceVersion := findResourceVersion(string(obj.GetUID()), resourceVersions.Versions)
		currentResourceVersion, err := strconv.ParseInt(obj.GetResourceVersion(), 10, 64)
		if err != nil {
			continue
		}

		if currentResourceVersion > lastResourceVersion {
			if err := c.Publish(cloudeventCtx, eventType, obj); err != nil {
				return err
			}
		}
	}

	// the manifests do not exist in the hub, but exist in the spoke, delete them
	for _, rv := range resourceVersions.Versions {
		obj, exists := c.getObj(rv.ResourceID, objs)
		if exists {
			continue
		}

		obj.SetDeletionTimestamp(&metav1.Time{})
		if err := c.Publish(cloudeventCtx, eventType, obj); err != nil {
			return err
		}
	}

	return nil
}

func (c *CloudEventSourceClient[T]) generateStatusEvent(source, clusterName string, obj T) (*resourceEvent[T], error) {
	objs, err := c.lister.List(source, clusterName)
	if err != nil {
		return nil, err
	}

	lastObj, exists := c.getObj(string(obj.GetUID()), objs)
	if !exists {
		return nil, nil
	}

	lastStatusHash, err := c.statusHashGetter.Get(lastObj)
	if err != nil {
		klog.Warningf("failed to hash object %s status, %v", lastObj.GetUID(), err)
		return nil, err
	}

	currentStatusHash, err := c.statusHashGetter.Get(obj)
	if err != nil {
		klog.Warningf("failed to hash object %s status, %v", obj.GetUID(), err)
		return nil, nil
	}

	if lastStatusHash == currentStatusHash {
		return nil, nil
	}

	return &resourceEvent[T]{Type: StatusModified, Object: obj}, nil
}

func (c *CloudEventSourceClient[T]) getObj(resourceID string, objs []T) (obj T, exists bool) {
	for _, obj := range objs {
		if string(obj.GetUID()) == resourceID {
			return obj, true
		}
	}

	return obj, false
}

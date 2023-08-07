package cloudevent

import (
	"context"
	"fmt"
	"strconv"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/google/uuid"

	"k8s.io/klog/v2"

	"open-cluster-management.io/work/pkg/clients/cloudevent/eventtype"
	"open-cluster-management.io/work/pkg/clients/cloudevent/payload"
	"open-cluster-management.io/work/pkg/clients/cloudevent/protocol"
)

type resourceEvent[T ResourceObject] struct {
	Type   ResourceEventType
	Object T
}

type CloudEventAgentClient[T ResourceObject] struct {
	contextGetter    protocol.ContextGetter
	subClient        cloudevents.Client
	pubClient        cloudevents.Client
	lister           Lister[T]
	codecs           map[eventtype.GroupVersionResource]Codec[T]
	statusHashGetter StatusHashGetter[T]
	source           string
	clusterName      string
}

func NewCloudEventAgentClient[T ResourceObject](
	contextGetter protocol.ContextGetter,
	subClient, pubClient cloudevents.Client,
	lister Lister[T],
	statusHashGetter StatusHashGetter[T],
	source, clusterName string,
) *CloudEventAgentClient[T] {
	return &CloudEventAgentClient[T]{
		contextGetter:    contextGetter,
		subClient:        subClient,
		pubClient:        pubClient,
		lister:           lister,
		codecs:           make(map[eventtype.GroupVersionResource]Codec[T]),
		statusHashGetter: statusHashGetter,
		source:           source,
		clusterName:      clusterName,
	}
}

func (c *CloudEventAgentClient[T]) WithCodec(gvr eventtype.GroupVersionResource, codec Codec[T]) {
	c.codecs[gvr] = codec
}

// agent requests to sync resource specs from one source
func (c *CloudEventAgentClient[T]) Resync(ctx context.Context, eventType eventtype.CloudEventType) error {
	if eventType.SubResource != eventtype.SubResourceSpec {
		return fmt.Errorf("unsupported event type %s", eventType)
	}

	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String())
	evt.SetType(eventType.String())
	evt.SetTime(time.Now())
	evt.SetSource(c.source)
	evt.SetExtension("clustername", c.clusterName)
	c.contextGetter.SetProtocolExtension(ctx, SourceAll, c.clusterName, &evt)

	objs, err := c.lister.List(c.source, c.clusterName)
	if err != nil {
		return err
	}

	resourceVersions := &payload.ResourceVersionList{Versions: make([]payload.ResourceVersion, 0, len(objs))}
	for i, obj := range objs {
		resourceVersion, err := strconv.ParseInt(obj.GetResourceVersion(), 10, 64)
		if err != nil {
			return err
		}

		resourceVersions.Versions[i] = payload.ResourceVersion{
			ResourceID:      string(obj.GetUID()),
			ResourceVersion: resourceVersion,
		}
	}

	if err := evt.SetData(cloudevents.ApplicationJSON, resourceVersions); err != nil {
		return fmt.Errorf("failed to set data to cloud event: %v", err)
	}

	if result := c.pubClient.Send(ctx, evt); cloudevents.IsUndelivered(result) {
		return fmt.Errorf("failed to send: %v", result)
	}

	klog.Infof("Sent resync request:\n%s", evt)
	return nil
}

// agent send resource status back to sources
func (c *CloudEventAgentClient[T]) Publish(ctx context.Context, eventType eventtype.CloudEventType, obj T) error {
	codec, ok := c.codecs[eventType.GroupVersionResource]
	if !ok {
		return fmt.Errorf("failed to find the encoder for event type %s", eventType)
	}

	if eventType.SubResource != eventtype.SubResourceStatus {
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

// agent responses the sources status resync request
// agent receives resource spec from sources
func (c *CloudEventAgentClient[T]) Subscribe(ctx context.Context, handlers ...ResourceHandler[T]) error {
	if err := c.subClient.StartReceiver(ctx, func(ctx context.Context, evt cloudevents.Event) {
		klog.Infof("Received event:\n%s", evt)
		eventType, err := eventtype.ParseCloudEventType(evt.Type())
		if err != nil {
			klog.Errorf("failed to parse cloud event type, %v", err)
			return
		}

		if eventType.Action == eventtype.ResyncRequestAction && eventType.SubResource == eventtype.SubResourceStatus {
			if err := c.resyncStatus(ctx, eventType.GroupVersionResource, &evt); err != nil {
				klog.Errorf("failed to resync manifestsstatus, %v", err)
			}

			return
		}

		decoder, ok := c.codecs[eventType.GroupVersionResource]
		if !ok {
			klog.Warningf("failed to find the decoder for event type %s, ignore", eventType)
			return
		}

		if eventType.SubResource != eventtype.SubResourceSpec {
			klog.Warningf("unsupported event type %s, ignore", eventType)
			return
		}
		obj, err := decoder.Decode(&evt)
		if err != nil {
			klog.Errorf("failed to decode spec, %v", err)
			return
		}

		event, err := c.generateSpecEvent(evt.Context.GetSource(), c.clusterName, obj)
		if err != nil {
			klog.Errorf("failed to generate spec event, %v", err)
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

// spoke responses hub resync request
func (c *CloudEventAgentClient[T]) resyncStatus(
	ctx context.Context, gvr eventtype.GroupVersionResource, evt *cloudevents.Event) error {
	statusHashes, err := payload.DecodeStatusResyncRequest(evt)
	if err != nil {
		return err
	}

	eventType := eventtype.CloudEventType{
		GroupVersionResource: gvr,
		SubResource:          eventtype.SubResourceSpec,
		Action:               eventtype.ResyncResponseAction,
	}

	objs, err := c.lister.List(c.source, c.clusterName)
	if err != nil {
		return err
	}

	for _, obj := range objs {
		lastHash, ok := findStatusHash(string(obj.GetUID()), statusHashes.Hashes)
		if !ok {
			// the manifest is not on the hub, but exists on the spoke, ignore this work,
			// wait for the hub delete the manifest
			klog.Infof("The work %s is not found from the hub, ignore", obj.GetUID())
			continue
		}

		currentHash, err := c.statusHashGetter.Get(obj)
		if err != nil {
			continue
		}

		if currentHash == lastHash {
			// the status is not changed, do nothing
			continue
		}

		if err := c.Publish(
			c.contextGetter.ResyncRespContext(ctx, SourceAll, c.clusterName, evt), eventType, obj); err != nil {
			return err
		}
	}

	return nil
}

func (c *CloudEventAgentClient[T]) generateSpecEvent(source, clusterName string, obj T) (*resourceEvent[T], error) {
	objs, err := c.lister.List(source, clusterName)
	if err != nil {
		return nil, err
	}

	lastObj, exists := c.getObj(string(obj.GetUID()), objs)

	if !exists {
		return &resourceEvent[T]{Type: Added, Object: obj}, nil
	}

	if !obj.GetDeletionTimestamp().IsZero() {
		return &resourceEvent[T]{Type: Deleted, Object: obj}, nil
	}

	if obj.GetResourceVersion() == lastObj.GetResourceVersion() {
		return nil, nil
	}

	return &resourceEvent[T]{Type: Modified, Object: obj}, nil
}

func (c *CloudEventAgentClient[T]) getObj(resourceID string, objs []T) (obj T, exists bool) {
	for _, obj := range objs {
		if string(obj.GetUID()) == resourceID {
			return obj, true
		}
	}

	return obj, false
}

func findResourceVersion(id string, versions []payload.ResourceVersion) int64 {
	for _, version := range versions {
		if id == version.ResourceID {
			return version.ResourceVersion
		}
	}

	return 0
}

func findStatusHash(id string, hashes []payload.ResourceStatusHash) (string, bool) {
	for _, hash := range hashes {
		if id == hash.ResourceID {
			return hash.StatusHash, true
		}
	}

	return "", false
}

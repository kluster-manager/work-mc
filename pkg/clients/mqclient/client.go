package mqclient

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	cloudeventscontext "github.com/cloudevents/sdk-go/v2/context"
	"github.com/google/uuid"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"open-cluster-management.io/work/pkg/clients/mqclient/payload"
)

const resyncRespTopicKey = "resyncresptopic"

type MessageQueueClient[T ManifestObject] struct {
	subClient        cloudevents.Client
	pubClient        cloudevents.Client
	lister           Lister[T]
	decoders         map[GroupVersionResource]Decoder[T]
	encoders         map[GroupVersionResource]Encoder[T]
	statusHashGetter StatusHashGetter[T]
	clusterName      string
	sourceHash       string
	source           string
}

func NewMessageQueueClient[T ManifestObject](
	clusterName, sourceHash, source string,
	subClient, pubClinet cloudevents.Client,
	lister Lister[T],
	statusHashGetter StatusHashGetter[T],
) *MessageQueueClient[T] {
	return &MessageQueueClient[T]{
		subClient:        subClient,
		pubClient:        pubClinet,
		lister:           lister,
		decoders:         make(map[GroupVersionResource]Decoder[T]),
		encoders:         make(map[GroupVersionResource]Encoder[T]),
		statusHashGetter: statusHashGetter,
		clusterName:      clusterName,
		sourceHash:       sourceHash,
		source:           source,
	}
}

func (c *MessageQueueClient[T]) GetSourceHash() string {
	return c.sourceHash
}

func (c *MessageQueueClient[T]) GetClusterName() string {
	return c.clusterName
}

func (c *MessageQueueClient[T]) WithEventDataHandler(gvr GroupVersionResource, encoder Encoder[T], decoder Decoder[T]) {
	c.decoders[gvr] = decoder
	c.encoders[gvr] = encoder
}

func (c *MessageQueueClient[T]) Resync(ctx context.Context, eventType CloudEventType) error {
	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String())
	evt.SetType(eventType.String())
	evt.SetTime(time.Now())

	switch eventType.SubResource {
	case SubResourceSpec:
		evt.SetSource(c.clusterName)
		if len(cloudeventscontext.TopicFrom(ctx)) != 0 {
			//TODO set the topic from outside
			evt.SetExtension(resyncRespTopicKey, fmt.Sprintf("sources/+/clusters/%s/spec", c.clusterName))
		}
		evt.SetExtension("clusterName", c.clusterName)

		objs, err := c.lister.List(c.source, c.clusterName)
		if err != nil {
			return err
		}

		resourceVersions := &payload.ManifestVersionList{Versions: make([]payload.ManifestVersion, 0, len(objs))}
		for i, obj := range objs {
			resourceVersion, err := strconv.ParseInt(obj.GetResourceVersion(), 10, 64)
			if err != nil {
				return err
			}

			resourceVersions.Versions[i] = payload.ManifestVersion{
				ResourceID:      string(obj.GetUID()),
				ResourceVersion: resourceVersion,
			}
		}

		if err := evt.SetData(cloudevents.ApplicationJSON, resourceVersions); err != nil {
			return fmt.Errorf("failed to set data to cloud event: %v", err)
		}
	case SubResourceStatus:
		evt.SetSource(fmt.Sprintf("%s/%s", c.sourceHash, c.source))
		if len(cloudeventscontext.TopicFrom(ctx)) != 0 {
			//TODO set the topic from outside
			evt.SetExtension(resyncRespTopicKey, fmt.Sprintf("sources/%s/clusters/+/status", c.sourceHash))
		}

		// TODO list objets from all clusters
		objs, err := c.lister.List(c.source, "")
		if err != nil {
			return err
		}

		hashes := &payload.ManifestStatusHashList{Hashes: make([]payload.ManifestStatusHash, 0, len(objs))}
		for i, obj := range objs {
			statusHash, err := c.statusHashGetter.Get(obj)
			if err != nil {
				return err
			}

			hashes.Hashes[i] = payload.ManifestStatusHash{
				ResourceID: string(obj.GetUID()),
				StatusHash: statusHash,
			}
		}

		if err := evt.SetData(cloudevents.ApplicationJSON, hashes); err != nil {
			return fmt.Errorf("failed to set data to cloud event: %v", err)
		}
	default:
		return fmt.Errorf("unsupported event source %s", eventType)
	}

	if result := c.pubClient.Send(ctx, evt); cloudevents.IsUndelivered(result) {
		return fmt.Errorf("failed to send: %v", result)
	}

	klog.Infof("Sent resync request:\n%s", evt)
	return nil
}

func (c *MessageQueueClient[T]) Publish(ctx context.Context, eventType CloudEventType, obj T) error {
	topic := cloudeventscontext.TopicFrom(ctx)
	klog.Infof("publishing event to topic %s", topic)
	encoder, ok := c.encoders[eventType.GroupVersionResource]
	if !ok {
		return fmt.Errorf("failed to find the encoder for event type %s", eventType)
	}

	var evt *cloudevents.Event
	var err error
	switch eventType.SubResource {
	case SubResourceSpec:
		evt, err = encoder.EncodeSpec(eventType.String(), fmt.Sprintf("%s/%s", c.sourceHash, c.source), obj)
		if err != nil {
			return err
		}
	case SubResourceStatus:
		evt, err = encoder.EncodeStatus(eventType.String(), c.clusterName, obj)
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported event eventType %s", eventType)
	}

	if result := c.pubClient.Send(ctx, *evt); cloudevents.IsUndelivered(result) {
		return fmt.Errorf("failed to send event %s, %v", evt, result)
	}

	klog.Infof("Sent event:\n%s", evt)
	return nil
}

func (c *MessageQueueClient[T]) Subscribe(ctx context.Context, handlers ...ResourceHandler[T]) error {
	if err := c.subClient.StartReceiver(ctx, func(ctx context.Context, evt cloudevents.Event) {
		klog.Infof("Received event:\n%s", evt)
		eventType, err := ParseCloudEventType(evt.Type())
		if err != nil {
			klog.Errorf("failed to parse cloud event type, %v", err)
			return
		}

		if eventType.Action == ResyncRequestAction {
			switch eventType.SubResource {
			case SubResourceSpec:
				if err := c.resyncSpecs(ctx, eventType.GroupVersionResource, &evt); err != nil {
					klog.Errorf("failed to resync manifests, %v", err)
				}
			case SubResourceStatus:
				if err := c.resyncStatus(ctx, eventType.GroupVersionResource, &evt); err != nil {
					klog.Errorf("failed to resync manifestsstatus, %v", err)
				}
			default:
				klog.Errorf("unsupported event type %s", eventType)
			}

			return
		}

		decoder, ok := c.decoders[eventType.GroupVersionResource]
		if !ok {
			klog.Warningf("failed to find the decoder for event type %s, skip", eventType)
			return
		}

		switch eventType.SubResource {
		case SubResourceSpec:
			obj, err := decoder.DecodeSpec(&evt)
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
		case SubResourceStatus:
			clusterName, err := evt.Context.GetExtension("clusterName")
			if err != nil {
				klog.Errorf("failed to find cluster name, %v", err)
				return
			}

			obj, err := decoder.DecodeStatus(&evt)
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
		default:
			klog.Errorf("unsupported event type %s", eventType)
		}
	}); err != nil {
		return err
	}

	return nil
}

// hub responses spoke resync request
func (c *MessageQueueClient[T]) resyncSpecs(ctx context.Context, gvr GroupVersionResource, evt *cloudevents.Event) error {
	resourceVersions, err := payload.DecodeSpecResyncRequest(evt)
	if err != nil {
		return err
	}

	eventType := CloudEventType{
		GroupVersionResource: gvr,
		SubResource:          SubResourceSpec,
		Action:               ResyncResponseAction,
	}

	clusterName, err := evt.Context.GetExtension("clusterName")
	if err != nil {
		return err
	}

	objs, err := c.lister.List(evt.Context.GetSource(), fmt.Sprintf("%s", clusterName))
	if err != nil {
		return err
	}

	cloudeventCtx := c.toCloudEventContext(ctx, evt)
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

// spoke responses hub resync request
func (c *MessageQueueClient[T]) resyncStatus(ctx context.Context, gvr GroupVersionResource, evt *cloudevents.Event) error {
	statusHashes, err := payload.DecodeStatusResyncRequest(evt)
	if err != nil {
		return err
	}

	eventType := CloudEventType{
		GroupVersionResource: gvr,
		SubResource:          SubResourceSpec,
		Action:               ResyncResponseAction,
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

		if err := c.Publish(c.toCloudEventContext(ctx, evt), eventType, obj); err != nil {
			return err
		}
	}

	return nil
}

func (c *MessageQueueClient[T]) generateSpecEvent(source, clusterName string, obj T) (*Event[T], error) {
	objs, err := c.lister.List(source, clusterName)
	if err != nil {
		return nil, err
	}

	lastObj, exists := c.getObj(string(obj.GetUID()), objs)

	if !exists {
		return &Event[T]{Type: Added, Object: obj}, nil
	}

	if !obj.GetDeletionTimestamp().IsZero() {
		return &Event[T]{Type: Deleted, Object: obj}, nil
	}

	if obj.GetResourceVersion() == lastObj.GetResourceVersion() {
		return nil, nil
	}

	return &Event[T]{Type: Modified, Object: obj}, nil
}

func (c *MessageQueueClient[T]) generateStatusEvent(source, clusterName string, obj T) (*Event[T], error) {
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

	return &Event[T]{Type: StatusModified, Object: obj}, nil
}

// TODO support more protocols
func (c *MessageQueueClient[T]) toCloudEventContext(ctx context.Context, evt *cloudevents.Event) context.Context {
	resyncRespTopic, err := evt.Context.GetExtension(resyncRespTopicKey)
	if err != nil {
		klog.Warningf("the %s is not found, %v", err)
		return ctx
	}

	eventType, err := ParseCloudEventType(evt.Context.GetType())
	if err != nil {
		klog.Warningf("failed to parse cloud event type, %v", err)
		return ctx
	}

	switch eventType.SubResource {
	case SubResourceSpec:
		return cloudeventscontext.WithTopic(ctx, strings.Replace(fmt.Sprintf("%s", resyncRespTopic), "+", c.sourceHash, -1))
	case SubResourceStatus:
		return cloudeventscontext.WithTopic(ctx, strings.Replace(fmt.Sprintf("%s", resyncRespTopic), "+", c.clusterName, -1))
	default:
		klog.Errorf("unsupported event type %s", eventType)
		return ctx
	}
}

func (c *MessageQueueClient[T]) getObj(resourceID string, objs []T) (obj T, exists bool) {
	for _, obj := range objs {
		if string(obj.GetUID()) == resourceID {
			return obj, true
		}
	}

	return obj, false
}

func findResourceVersion(id string, versions []payload.ManifestVersion) int64 {
	for _, version := range versions {
		if id == version.ResourceID {
			return version.ResourceVersion
		}
	}

	return 0
}

func findStatusHash(id string, hashes []payload.ManifestStatusHash) (string, bool) {
	for _, hash := range hashes {
		if id == hash.ResourceID {
			return hash.StatusHash, true
		}
	}

	return "", false
}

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

const resyncRespTopicKey = "resyncRespTopic"

type MessageQueueClient[T ManifestObject] struct {
	subClient        cloudevents.Client
	pubClient        cloudevents.Client
	lister           Lister[T]
	decoders         map[GroupVersionResource]Decoder[T]
	encoders         map[GroupVersionResource]Encoder[T]
	statusHashGetter StatusHashGetter[T]
	result           chan Event[T]
	source           string
	clusterName      string
}

func NewMessageQueueClient[T ManifestObject](
	source string,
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
		result:           make(chan Event[T]),
		source:           source,
	}
}

func (c *MessageQueueClient[T]) WithEventDataHandler(gvr GroupVersionResource, encoder Encoder[T], decoder Decoder[T]) {
	c.decoders[gvr] = decoder
	c.encoders[gvr] = encoder
}

func (c *MessageQueueClient[T]) WithClusterName(clusterName string) {
	c.clusterName = clusterName
}

func (c *MessageQueueClient[T]) Resync(ctx context.Context, eventType CloudEventType) error {
	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String()) // TODO do we need to set id, time and data content type??
	evt.SetSource(c.source)
	evt.SetType(fmt.Sprintf("%s", eventType))
	evt.SetTime(time.Now())

	switch eventType.SubResource {
	case SubResourceSpec:
		if len(cloudeventscontext.TopicFrom(ctx)) != 0 {
			//TODO set the topic from outside
			evt.SetExtension(resyncRespTopicKey, fmt.Sprintf("clusters/%s/manifests", c.clusterName))
		}

		objs := c.lister.List()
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
		if len(cloudeventscontext.TopicFrom(ctx)) != 0 {
			//TODO set the topic from outside
			evt.SetExtension(resyncRespTopicKey, "clusters/+/manifestsstatus")
		}

		objs := c.lister.List()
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
	encoder, ok := c.encoders[eventType.GroupVersionResource]
	if !ok {
		return fmt.Errorf("failed to find the encoder for event type %s", eventType)
	}

	var evt *cloudevents.Event
	var err error
	switch eventType.SubResource {
	case SubResourceSpec:
		evt, err = encoder.EncodeSpec(fmt.Sprintf("%s", eventType), c.source, obj)
		if err != nil {
			return err
		}
	case SubResourceStatus:
		evt, err = encoder.EncodeStatus(fmt.Sprintf("%s", eventType), c.source, obj)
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

func (c *MessageQueueClient[T]) Subscribe(ctx context.Context) error {
	if err := c.subClient.StartReceiver(ctx, func(ctx context.Context, evt cloudevents.Event) {
		klog.Infof("Received event:\n%s", evt)
		eventType, err := ParseCloudEventType(evt.Type())
		if err != nil {
			klog.Errorf("failed to parse cloud event type, %v", err)
			return
		}

		decoder, ok := c.decoders[eventType.GroupVersionResource]
		if !ok {
			klog.Errorf("failed to find the decoder for event type %s", eventType)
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

		switch eventType.SubResource {
		case SubResourceSpec:
			obj, err := decoder.DecodeSpec(&evt)
			if err != nil {
				klog.Errorf("failed to decode manifests, %v", err)
				return
			}

			if event := c.generateManifestEvent(obj); event != nil {
				c.result <- *event
			}
		case SubResourceStatus:
			obj, err := decoder.DecodeStatus(&evt)
			if err != nil {
				klog.Errorf("failed to decode manifestsstatus, %v", err)
				return
			}

			if event := c.generateManifestStatusEvent(obj); event != nil {
				c.result <- *event
			}
		default:
			klog.Errorf("unsupported event type %s", eventType)
		}
	}); err != nil {
		return err
	}

	return nil
}

func (c *MessageQueueClient[T]) SubscriptionResultChan() <-chan Event[T] {
	return c.result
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

	cloudeventCtx := c.toCloudEventContext(ctx, evt)

	for _, obj := range c.lister.List() {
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
		obj, exists := c.getObj(rv.ResourceID)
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

	for _, obj := range c.lister.List() {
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

func (c *MessageQueueClient[T]) generateManifestEvent(obj T) *Event[T] {
	lastObj, exists := c.getObj(string(obj.GetUID()))

	if !exists {
		return &Event[T]{Type: Added, Object: obj}
	}

	if !obj.GetDeletionTimestamp().IsZero() {
		return &Event[T]{Type: Deleted, Object: obj}
	}

	if obj.GetResourceVersion() == lastObj.GetResourceVersion() {
		return nil
	}

	return &Event[T]{Type: Modified, Object: obj}
}

func (c *MessageQueueClient[T]) generateManifestStatusEvent(obj T) *Event[T] {
	lastObj, exists := c.getObj(string(obj.GetUID()))
	if !exists {
		return nil
	}

	lastStatusHash, err := c.statusHashGetter.Get(lastObj)
	if err != nil {
		klog.Warningf("failed to hash object %s status, %v", lastObj.GetUID(), err)
		return nil
	}

	currentStatusHash, err := c.statusHashGetter.Get(obj)
	if err != nil {
		klog.Warningf("failed to hash object %s status, %v", obj.GetUID(), err)
		return nil
	}

	if lastStatusHash == currentStatusHash {
		return nil
	}

	return &Event[T]{Type: StatusModified, Object: obj}
}

// TODO support more protocals
func (c *MessageQueueClient[T]) toCloudEventContext(ctx context.Context, evt *cloudevents.Event) context.Context {
	resyncRespTopic, err := evt.Context.GetExtension(resyncRespTopicKey)
	if err != nil {
		klog.Infof("the %s is not found, %v", err)
		return ctx
	}

	return cloudeventscontext.WithTopic(ctx, strings.Replace(fmt.Sprintf("%s", resyncRespTopic), "+", c.clusterName, -1))
}

func (c *MessageQueueClient[T]) getObj(resourceID string) (obj T, exists bool) {
	for _, obj := range c.lister.List() {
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

package mqclient

import (
	"context"
	"fmt"
	"strings"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	cecontext "github.com/cloudevents/sdk-go/v2/context"
	"github.com/google/uuid"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"open-cluster-management.io/work/pkg/clients/mqclient/payload"
)

const (
	manifestsResyncRequest        = "io.open-cluster-management.v1.manifests.resync_request"
	manifestsResyncResponse       = "io.open-cluster-management.v1.manifests.resync_response"
	manifestsstatusResyncRequest  = "io.open-cluster-management.v1.manifestsstatus.resync_request"
	manifestsstatusResyncResponse = "io.open-cluster-management.v1.manifestsstatus.resync_response"
)

type MessageQueueClient[T ManifestObject] struct {
	subClient        cloudevents.Client
	pubClient        cloudevents.Client
	lister           Lister[T]
	decoder          Decoder[T]
	encoder          Encoder[T]
	statusHashGetter StatusHashGetter[T]
	result           chan Event[T]
}

func NewMessageQueueClient[T ManifestObject](
	subClient, pubClinet cloudevents.Client,
	lister Lister[T],
	decoder Decoder[T],
	encoder Encoder[T],
	statusHashGetter StatusHashGetter[T],
) *MessageQueueClient[T] {
	return &MessageQueueClient[T]{
		subClient:        subClient,
		pubClient:        pubClinet,
		lister:           lister,
		decoder:          decoder,
		encoder:          encoder,
		statusHashGetter: statusHashGetter,
		result:           make(chan Event[T]),
	}
}

func (c *MessageQueueClient[T]) Resync(ctx context.Context, source string) error {
	var eventType string
	var data any
	_, _, resourceType := SplitSource(source)

	objs := c.lister.List()
	switch {
	case resourceType == "resyncmanifests":
		resourceVersions := &payload.ManifestVersionList{Versions: make([]payload.ManifestVersion, 0, len(objs))}
		for i, obj := range objs {
			resourceVersion, err := ParseResourceVersion(obj.GetResourceVersion())
			if err != nil {
				return err
			}

			resourceVersions.Versions[i] = payload.ManifestVersion{
				ResourceID:      string(obj.GetUID()),
				ResourceVersion: resourceVersion,
			}
		}

		eventType = manifestsResyncRequest
		data = resourceVersions
	case resourceType == "resyncmanifestsstatus":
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

		eventType = manifestsstatusResyncRequest
		data = hashes
	default:
		return fmt.Errorf("unsupported event source %s", source)
	}

	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String()) // TODO do we need to set id, time and data content type??
	evt.SetSource(source)
	evt.SetType(eventType)
	evt.SetTime(time.Now())
	evt.SetDataContentType(cloudevents.ApplicationJSON)
	if err := evt.SetData(cloudevents.ApplicationJSON, data); err != nil {
		return fmt.Errorf("failed to set data to cloud event: %v", err)
	}

	// TODO we may build different cloud event context with different event system
	if result := c.pubClient.Send(cecontext.WithTopic(ctx, source), evt); cloudevents.IsUndelivered(result) {
		return fmt.Errorf("failed to send: %v", result)
	}

	klog.Infof("Sent resync request:\n%s", evt)
	return nil
}

func (c *MessageQueueClient[T]) Publish(ctx context.Context, eventType, source string, obj T) error {
	var evt *cloudevents.Event
	var err error

	_, _, resourceType := SplitSource(source)
	switch {
	case resourceType == "manifests":
		evt, err = c.encoder.EncodeManifest(eventType, source, obj)
		if err != nil {
			return err
		}
	case resourceType == "manifestsstatus":
		evt, err = c.encoder.EncodeManifestStatus(eventType, source, obj)
		if err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported event source %s", source)
	}

	// TODO we may build different cloud event context with different event system
	if result := c.pubClient.Send(cecontext.WithTopic(ctx, source), *evt); cloudevents.IsUndelivered(result) {
		return fmt.Errorf("failed to send event [%s] %s, %v", source, evt, result)
	}

	klog.Infof("Sent event:\n%s", evt)
	return nil
}

func (c *MessageQueueClient[T]) Subscribe(ctx context.Context) error {
	if err := c.subClient.StartReceiver(ctx, func(ctx context.Context, evt cloudevents.Event) {
		klog.Infof("Received event:\n%s", evt)
		source := evt.Source()
		_, clusterName, resourceType := SplitSource(source)
		switch resourceType {
		case "resyncmanifests":
			if err := c.resyncManifests(ctx, clusterName, &evt); err != nil {
				klog.Errorf("failed to resync manifests, %v", err)
			}
		case "resyncmanifestsstatus":
			if err := c.resyncManifestsStatus(ctx, &evt); err != nil {
				klog.Errorf("failed to resync manifestsstatus, %v", err)
			}
		case "manifests":
			obj, err := c.decoder.DecodeManifest(&evt)
			if err != nil {
				klog.Errorf("failed to decode manifests, %v", err)
			}
			if event := c.generateManifestEvent(obj); event != nil {
				c.result <- *event
			}
		case "manifestsstatus":
			obj, err := c.decoder.DecodeManifestStatus(&evt)
			if err != nil {
				klog.Errorf("failed to decode manifestsstatus, %v", err)
			}
			if event := c.generateManifestStatusEvent(obj); event != nil {
				c.result <- *event
			}
		default:
			klog.Errorf("unsupported event source %s", source)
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
func (c *MessageQueueClient[T]) resyncManifests(ctx context.Context, clusterName string, evt *cloudevents.Event) error {
	resourceVersions, err := DecodeSpecResyncRequest(evt)
	if err != nil {
		return err
	}

	for _, obj := range c.lister.List() {
		lastResourceVersion := FindResourceVersion(string(obj.GetUID()), resourceVersions.Versions)
		currentResourceVersion, err := ParseResourceVersion(obj.GetResourceVersion())
		if err != nil {
			continue
		}

		if currentResourceVersion > lastResourceVersion {
			soruce := strings.Replace(ManifestsSource, "+", obj.GetNamespace(), -1)
			if err := c.Publish(ctx, manifestsResyncResponse, soruce, obj); err != nil {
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
		soruce := strings.Replace(ManifestsSource, "+", obj.GetNamespace(), -1)
		if err := c.Publish(ctx, manifestsResyncResponse, soruce, obj); err != nil {
			return err
		}
	}

	return nil
}

// spoke responses hub resync request
func (c *MessageQueueClient[T]) resyncManifestsStatus(ctx context.Context, evt *cloudevents.Event) error {
	statusHashes, err := DecodeStatusResyncRequest(evt)
	if err != nil {
		return err
	}

	for _, obj := range c.lister.List() {
		lastHash, ok := FindStatusHash(string(obj.GetUID()), statusHashes.Hashes)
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

		soruce := strings.Replace(ManifestsStatusSource, "+", obj.GetNamespace(), -1)
		if err := c.Publish(ctx, manifestsstatusResyncResponse, soruce, obj); err != nil {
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

func (c *MessageQueueClient[T]) getObj(resourceID string) (obj T, exists bool) {
	for _, obj := range c.lister.List() {
		if string(obj.GetUID()) == resourceID {
			return obj, true
		}
	}

	return obj, false
}

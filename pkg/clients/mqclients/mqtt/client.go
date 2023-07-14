package mqtt

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"strconv"
	"strings"
	"time"

	cemqtt "github.com/cloudevents/sdk-go/protocol/mqtt_paho/v2"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	cecontext "github.com/cloudevents/sdk-go/v2/context"
	"github.com/eclipse/paho.golang/paho"
	"github.com/google/uuid"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclients/decoder"
	"open-cluster-management.io/work/pkg/clients/mqclients/encoder"
	"open-cluster-management.io/work/pkg/clients/mqclients/payload"
	"open-cluster-management.io/work/pkg/clients/watcher"
	"open-cluster-management.io/work/pkg/spoke/controllers"
)

type MQTTClient struct {
	options     *MQTTClientOptions
	encoder     encoder.Encoder
	decoder     decoder.Decoder
	subClient   cloudevents.Client
	pubClient   cloudevents.Client
	eventChan   chan *cloudevents.Event
	store       cache.Store
	clusterName string
}

func NewMQTTClient(options *MQTTClientOptions, clusterName string, restMapper meta.RESTMapper) *MQTTClient {
	return &MQTTClient{
		options:     options,
		encoder:     encoder.NewMQTTEncoder(clusterName),
		decoder:     decoder.NewMQTTDecoder(clusterName, restMapper),
		eventChan:   make(chan *cloudevents.Event),
		clusterName: clusterName,
	}
}

func (c *MQTTClient) SetStore(store cache.Store) {
	c.store = store
}

func (c *MQTTClient) GetByKey(namespace, name string) (*workv1.ManifestWork, error) {
	key := fmt.Sprintf("%s/%s", namespace, name)
	obj, exists, err := c.store.GetByKey(key)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, errors.NewNotFound(workv1.Resource("manifestwork"), name)
	}
	return obj.(*workv1.ManifestWork), nil
}

func (c *MQTTClient) Connect(ctx context.Context) error {
	clientIDPrefix := "hub"
	if len(c.clusterName) != 0 {
		clientIDPrefix = c.clusterName
	}

	subClient, err := c.getConnect(ctx, fmt.Sprintf("%s-sub-client", clientIDPrefix), c.options.SubQoS)
	if err != nil {
		return err
	}

	pubClient, err := c.getConnect(ctx, fmt.Sprintf("%s-pub-client", clientIDPrefix), c.options.PubQoS)
	if err != nil {
		return err
	}

	c.subClient = subClient
	c.pubClient = pubClient

	return nil
}

func (c *MQTTClient) Resync(ctx context.Context) error {
	_, _, resourceType := splitTopic(c.options.ResyncRequestTopic)

	evt, err := c.generateResyncRequestEvent(resourceType)
	if err != nil {
		klog.Errorf("failed to generate resync request event, %v", err)
		return err
	}

	if result := c.pubClient.Send(cecontext.WithTopic(ctx, c.options.ResyncRequestTopic), *evt); cloudevents.IsUndelivered(result) {
		klog.Errorf("failed to send: %v", result)
		return fmt.Errorf("failed to send: %v", result)
	} else {
		klog.Infof("Sent resync request resource type %s, reveived: %t", resourceType, cloudevents.IsACK(result))
	}

	return nil
}

func (c *MQTTClient) Publish(ctx context.Context, work *workv1.ManifestWork) error {
	return c.publish(ctx, work, false)
}

func (c *MQTTClient) publish(ctx context.Context, work *workv1.ManifestWork, force bool) error {
	clusterName := c.clusterName
	if len(clusterName) == 0 {
		clusterName = work.Namespace
	}
	topic := strings.Replace(c.options.PubTopic, "+", clusterName, -1)
	_, _, resourceType := splitTopic(topic)

	evt, err := c.generateRequestEvent(resourceType, work, force)
	if err != nil {
		klog.Errorf("failed to generate event, %v", err)
		return err
	}

	if evt != nil {
		if result := c.pubClient.Send(cecontext.WithTopic(ctx, topic), *evt); cloudevents.IsUndelivered(result) {
			klog.Errorf("failed to send: %v", result)
			return fmt.Errorf("failed to send: %v", result)
		} else {
			klog.Infof("Sent event - topic: [%s] - event:\n\t%s\n", topic, evt)
		}
	}

	return nil
}

func (c *MQTTClient) Subscribe(ctx context.Context, receiver watcher.Receiver) error {
	go func() {
		err := c.subClient.StartReceiver(ctx, c.receive)
		if err != nil {
			klog.Errorf("failed to start receiver: %v", err)
		} else {
			klog.Infof("receiver stopped\n")
		}
	}()

	klog.Infof("Subscribed to %s, %s", c.options.SubTopic, c.options.ResyncResponseTopic)

	for evt := range c.eventChan {
		klog.Infof("Received event - %s", evt)
		evtType := evt.Context.GetType()
		clusterName := evt.Context.GetSource()
		switch evtType {
		case "io.open-cluster-management.v1.manifestwork.specresync.requested":
			c.resyncSpecs(ctx, clusterName, evt)
		case "io.open-cluster-management.v1.manifestwork.statusresync.requested":
			c.resyncStatus(ctx, evt)
		case "io.open-cluster-management.v1.manifestwork.spec.created":
			work, err := c.decoder.DecodeSpec(evt)
			if err != nil {
				klog.Warningf("failed to decode event %v", err)
			}
			kubeEvent := c.generateSpecEvent(work)
			if kubeEvent != nil {
				receiver.Receive(*kubeEvent)
			}
		case "io.open-cluster-management.v1.manifestwork.status.updated":
			work, err := c.decoder.DecodeStatus(evt)
			if err != nil {
				klog.Warningf("failed to decode event %v", err)
			}
			kubeEvent := c.generateStatusEvent(work)
			if kubeEvent != nil {
				receiver.Receive(*kubeEvent)
			}
		default:
			klog.Warningf("unsupported event type %s", evtType)
		}
	}

	return nil
}

func (c *MQTTClient) receive(ctx context.Context, event cloudevents.Event) {
	c.eventChan <- &event
}

func (c *MQTTClient) generateRequestEvent(resourceType string, work *workv1.ManifestWork, force bool) (*cloudevents.Event, error) {
	switch {
	case resourceType == "manifests":
		return c.generateManifestsEvent(work, force)
	case resourceType == "manifestsstatus":
		return c.generateManifestsStatusEvent(work, force)
	default:
		return nil, fmt.Errorf("unsupported resource type %s", resourceType)
	}
}

func (c *MQTTClient) generateManifestsEvent(work *workv1.ManifestWork, force bool) (*cloudevents.Event, error) {
	lastObj, exists, err := c.store.Get(work)
	if err != nil {
		klog.Warningf("failed to get the work from store %v", err)
		return nil, nil
	}

	if exists {
		lastWork, ok := lastObj.(*workv1.ManifestWork)
		if !ok {
			klog.Warningf("failed to convert store object, %v", lastObj)
			return nil, nil
		}

		if work.DeletionTimestamp.IsZero() &&
			equality.Semantic.DeepEqual(lastWork.Spec, work.Spec) {
			if !force {
				klog.Infof("manifestwork spec is not changed, no need to publish spec event")
				return nil, nil
			}
		}
	}

	return c.encoder.EncodeSpec(work)
}

func (c *MQTTClient) generateManifestsStatusEvent(work *workv1.ManifestWork, force bool) (*cloudevents.Event, error) {
	lastObj, exists, err := c.store.Get(work)
	if err != nil {
		klog.Warningf("failed to get the work from store %v", err)
		return nil, nil
	}

	if !exists {
		// do nothing
		klog.Infof("manifestwork %s/%s is not found, do nothing", work.Namespace, work.Name)
		return nil, nil
	}

	lastWork, ok := lastObj.(*workv1.ManifestWork)
	if !ok {
		klog.Warningf("failed to convert store object, %v", lastObj)
		return nil, nil
	}

	if equality.Semantic.DeepEqual(lastWork.Status, work.Status) {
		if !force {
			klog.Infof("manifestwork %s/%s status is not changed, need not to publish status event", work.Namespace, work.Name)
			return nil, nil
		}
	}

	return c.encoder.EncodeStatus(work)
}

func (c *MQTTClient) generateSpecEvent(work *workv1.ManifestWork) *watch.Event {
	lastObj, exists, err := c.store.Get(work)
	if err != nil {
		klog.Errorf("failed to get the work from store %v", err)
		return nil
	}

	if !exists {
		klog.Infof("manifestwork %s/%s doesn't exist, adding create event", work.Namespace, work.Name)
		work.CreationTimestamp = metav1.Now()
		return &watch.Event{
			Type:   watch.Added,
			Object: work,
		}
	}

	lastWork, ok := lastObj.(*workv1.ManifestWork)
	if !ok {
		klog.Errorf("failed to convert store object, %v", lastObj)
		return nil
	}

	if !work.DeletionTimestamp.IsZero() {
		klog.Infof("manifestwork %s/%s is deleting", work.Namespace, work.Name)
		work.Generation = lastWork.Generation + 1
		work.Spec = lastWork.Spec
	}

	if work.Generation == lastWork.Generation {
		klog.Infof("manifestwork %s/%s is not changed, no need update event", work.Namespace, work.Name)
		return nil
	}

	// set required fields back
	work.CreationTimestamp = lastWork.CreationTimestamp
	work.Labels = lastWork.Labels
	work.Annotations = lastWork.Annotations
	work.Finalizers = lastWork.Finalizers
	work.Status = lastWork.Status

	return &watch.Event{
		Type:   watch.Modified,
		Object: work,
	}
}

func (c *MQTTClient) generateStatusEvent(work *workv1.ManifestWork) *watch.Event {
	lastWork := c.getCachedWork(work.UID)
	if lastWork == nil {
		klog.Infof("the work %s is not found", work.UID)
		return nil
	}

	work.Name = lastWork.Name
	work.Namespace = lastWork.Namespace
	work.Labels = lastWork.Labels
	work.Annotations = lastWork.Annotations
	work.DeletionTimestamp = lastWork.DeletionTimestamp
	work.Spec = lastWork.Spec

	if meta.IsStatusConditionTrue(work.Status.Conditions, payload.ManifestDeleted) {
		work.Finalizers = []string{}
		klog.Infof("Deleting manifestwork %s/%s", work.Namespace, work.Name)
		return &watch.Event{
			Type:   watch.Deleted,
			Object: work,
		}
	}

	// no status change
	if equality.Semantic.DeepEqual(lastWork.Status, work.Status) {
		return nil
	}

	// the work is handled by agent, we make sure the fainlizer here
	work.Finalizers = []string{controllers.ManifestWorkFinalizer}
	return &watch.Event{
		Type:   watch.Modified,
		Object: work,
	}
}

func (c *MQTTClient) getConnect(ctx context.Context, clientID string, qos int) (cloudevents.Client, error) {
	var conn net.Conn

	for i := 0; i <= c.options.ConnEstablishingRetry; i++ {
		var err error
		conn, err = net.Dial("tcp", c.options.BrokerHost)
		if err != nil {
			if i >= c.options.ConnEstablishingRetry {
				return nil, fmt.Errorf("failed to connect to MQTT broker %s, %v", c.options.BrokerHost, err)
			}

			klog.Warningf("Unable to connect to MQTT broker, %s, retrying", c.options.BrokerHost)
			time.Sleep(10 * time.Second)
			continue
		}

		break
	}

	cp := &paho.Connect{
		KeepAlive:  c.options.KeepAlive,
		ClientID:   clientID,
		CleanStart: true,
	}

	if len(c.options.Username) != 0 {
		cp.Username = c.options.Username
		cp.UsernameFlag = true
	}
	if len(c.options.Password) != 0 {
		cp.Password = []byte(c.options.Password)
		cp.PasswordFlag = true
	}

	cc := &paho.ClientConfig{
		Conn: conn,
	}

	p, err := cemqtt.New(ctx, cc, cp, "", []string{c.options.SubTopic, c.options.ResyncResponseTopic}, byte(qos), false)
	if err != nil {
		klog.Errorf("failed to create protocol: %v", err)
		return nil, fmt.Errorf("failed to create protocol: %v", err)
	}
	// defer p.Close(ctx)

	ceClient, err := cloudevents.NewClient(p)
	if err != nil {
		log.Fatalf("failed to create client, %v", err)
	}

	klog.Infof("Created cloudevents client with client ID %s that is connected to %s", clientID, c.options.BrokerHost)

	return ceClient, nil
}

func (c *MQTTClient) generateResyncRequestEvent(resourceType string) (*cloudevents.Event, error) {
	evt := cloudevents.NewEvent()
	evt.SetID(uuid.New().String())
	evt.SetTime(time.Now())
	evt.SetDataContentType("application/json")

	switch {
	case resourceType == "manifests":
		evt.SetType("io.open-cluster-management.v1.manifestwork.specresync.requested")
		evt.SetSource(c.clusterName)
		resourceVersions := &payload.ManifestVersionList{}
		if c.store != nil {
			objs := c.store.List()
			resourceVersions.Versions = make([]payload.ManifestVersion, 0, len(objs))
			for i, obj := range objs {
				work, ok := obj.(*workv1.ManifestWork)
				if !ok {
					continue
				}
				resourceVersion, err := strconv.ParseInt(work.ResourceVersion, 10, 64)
				if err != nil {
					continue
				}
				resourceVersions.Versions[i] = payload.ManifestVersion{
					ResourceID:      string(work.UID),
					ResourceVersion: resourceVersion,
				}
			}
		}
		if err := evt.SetData(cloudevents.ApplicationJSON, resourceVersions); err != nil {
			return nil, fmt.Errorf("failed to set data to cloud event: %v", err)
		}
	case resourceType == "manifestsstatus":
		evt.SetType("io.open-cluster-management.v1.manifestwork.statusresync.requested")
		evt.SetSource("manifestworkreplicaset-controller")
		hashes := &payload.ManifestStatusHashList{}
		if c.store != nil {
			objs := c.store.List()
			hashes.Hashes = make([]payload.ManifestStatusHash, 0, len(objs))
			for i, obj := range objs {
				work, ok := obj.(*workv1.ManifestWork)
				if !ok {
					continue
				}
				hash, err := workStatusHash(work)
				if err != nil {
					return nil, err
				}
				hashes.Hashes[i] = payload.ManifestStatusHash{
					ResourceID: string(work.UID),
					StatusHash: hash,
				}
			}
		}
		if err := evt.SetData(cloudevents.ApplicationJSON, hashes); err != nil {
			return nil, fmt.Errorf("failed to set data to cloud event: %v", err)
		}
	default:
		return nil, fmt.Errorf("unsupported resync resource type %s", resourceType)
	}

	return &evt, nil
}

func (c *MQTTClient) resyncSpecs(ctx context.Context, clusterName string, evt *cloudevents.Event) {
	if len(clusterName) == 0 {
		return
	}

	resourceVersions, err := c.decoder.DecodeSpecResyncRequest(evt)
	if err != nil {
		klog.Warningf("failed to get resource versions, %v", err)
		return
	}

	// TODO handle the manifestworks do not exist in the hub, but exist in the spoke
	works := c.store.List()
	for _, workObj := range works {
		work, ok := workObj.(*workv1.ManifestWork)
		if !ok {
			continue
		}

		if work.Namespace != clusterName {
			continue
		}

		// if a manifestwork does not exist in the spoke, using 0 as the last resource version
		lastResourceVersion := findWorkResourceVersion(string(work.UID), resourceVersions.Versions)
		currentResourceVersion, err := strconv.ParseInt(work.ResourceVersion, 10, 64)
		if err != nil {
			continue
		}

		if currentResourceVersion > lastResourceVersion {
			topic := strings.Replace(c.options.PubTopic, "+", work.Namespace, -1)
			payload, err := c.encoder.EncodeSpec(work)
			if err != nil {
				klog.Warningf("failed to encode spec, %v", err)
				continue
			}

			if err := c.publish(ctx, work, true); err != nil {
				klog.Warningf("failed to publish spec, %v", err)
				continue
			}

			klog.Infof("Send resync message [%s] %s", topic, payload)
		}
	}
}

func (c *MQTTClient) resyncStatus(ctx context.Context, evt *cloudevents.Event) {
	statusHashes, err := c.decoder.DecodeStatusResyncRequest(evt)
	if err != nil {
		klog.Warningf("failed to get resource status, %v", err)
		return
	}

	works := c.store.List()
	for _, workObj := range works {
		work, ok := workObj.(*workv1.ManifestWork)
		if !ok {
			continue
		}

		lastHash, ok := findWorkLastStatusHash(string(work.UID), statusHashes.Hashes)
		if !ok {
			// the work is not on the hub, but exists on the spoke, ignore this work,
			// wait for the hub clean up
			klog.Infof("the work %s is not found from the hub", work.Name)
			continue
		}

		currentHash, err := workStatusHash(work)
		if err != nil {
			continue
		}

		if currentHash == lastHash {
			// the status is not changed, do nothing
			continue
		}

		// publish the status
		payload, err := c.encoder.EncodeStatus(work)
		if err != nil {
			klog.Errorf("failed to encode status, %v", err)
			continue
		}

		if err := c.publish(ctx, work, true); err != nil {
			klog.Warningf("failed to publish status, %v", err)
			continue
		}

		klog.Infof("Send resync message [%s] %s", c.options.PubTopic, payload)
	}
}

func (c *MQTTClient) getCachedWork(id types.UID) *workv1.ManifestWork {
	if c.store == nil {
		return nil
	}

	for _, obj := range c.store.List() {
		work, ok := obj.(*workv1.ManifestWork)
		if !ok {
			klog.Infof("failed to convert store object, %v", obj)
			return nil
		}

		if work.UID == id {
			return work
		}
	}

	return nil
}

func splitTopic(topic string) (topicType, clusterName, resourceType string) {
	topics := strings.Split(topic, "/")
	if len(topics) != 3 {
		return topicType, clusterName, resourceType
	}

	return topics[0], topics[1], topics[2]
}

func workStatusHash(work *workv1.ManifestWork) (string, error) {
	statusBytes, err := json.Marshal(work.Status)
	if err != nil {
		return "", fmt.Errorf("failed to marshal work status, %v", err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(statusBytes)), nil
}

func findWorkLastStatusHash(id string, hashes []payload.ManifestStatusHash) (string, bool) {
	for _, hash := range hashes {
		if id == hash.ResourceID {
			return hash.StatusHash, true
		}
	}

	return "", false
}

func findWorkResourceVersion(id string, versions []payload.ManifestVersion) int64 {
	for _, version := range versions {
		if id == version.ResourceID {
			return version.ResourceVersion
		}
	}

	return 0
}

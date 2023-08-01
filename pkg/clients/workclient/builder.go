package workclient

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	workclientset "open-cluster-management.io/api/client/work/clientset/versioned"
	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclient"
	"open-cluster-management.io/work/pkg/clients/mqclient/protocol/mqtt"
	"open-cluster-management.io/work/pkg/clients/workclient/decoder"
	"open-cluster-management.io/work/pkg/clients/workclient/encoder"
	"open-cluster-management.io/work/pkg/clients/workclient/lister"
	"open-cluster-management.io/work/pkg/clients/workclient/receiver"
	"open-cluster-management.io/work/pkg/clients/workclient/statushash"
	"open-cluster-management.io/work/pkg/clients/workclient/watcher"
)

var (
	ManifestBundleGVR = mqclient.GroupVersionResource{
		Group:    "io.open-cluster-management.works",
		Version:  "v1alpha1",
		Resource: "manifestbundle",
	}
	ManifestGVR = mqclient.GroupVersionResource{
		Group:    "io.open-cluster-management.works",
		Version:  "v1alpha1",
		Resource: "manifest",
	}
)

type WorkClientHolder struct {
	workClientSet workclientset.Interface
	lister        *lister.ManifestWorkLister
}

func (c *WorkClientHolder) GetWorkClientSet() workclientset.Interface {
	return c.workClientSet
}

// TODO holder may be able to create informer to hide the set store?
func (c *WorkClientHolder) SetStore(store cache.Store) {
	c.lister.SetStore(store)
}

type WorkClientBuilder struct {
	hubKubeconfig *rest.Config
	mqttOptions   *mqtt.MQTTClientOptions
	eventTypes    []mqclient.GroupVersionResource
	clusterName   string
	source        string
	restMapper    meta.RESTMapper
}

func NewWorkClientBuilder(source string) *WorkClientBuilder {
	return &WorkClientBuilder{
		source: source,
	}
}

func (b *WorkClientBuilder) WithClusterName(clusterName string) *WorkClientBuilder {
	b.clusterName = clusterName
	b.mqttOptions.SetClusterName(clusterName)
	return b
}

func (b *WorkClientBuilder) WithCloudEventTypes(eventTypes ...mqclient.GroupVersionResource) *WorkClientBuilder {
	b.eventTypes = eventTypes
	return b
}

func (b *WorkClientBuilder) WithHubKubeConfig(hubKubeconfig *rest.Config) *WorkClientBuilder {
	b.hubKubeconfig = hubKubeconfig
	return b
}

func (b *WorkClientBuilder) WithMQTTOptions(options *mqtt.MQTTClientOptions) *WorkClientBuilder {
	b.mqttOptions = options
	return b
}

func (b *WorkClientBuilder) WithRestMapper(restMapper meta.RESTMapper) *WorkClientBuilder {
	b.restMapper = restMapper
	return b
}

func (b *WorkClientBuilder) NewWorkClientHolder(ctx context.Context) (*WorkClientHolder, error) {
	lister := &lister.ManifestWorkLister{}
	workClientSet := &workClientSet{}
	if b.hubKubeconfig != nil {
		kubeWorkClientSet, err := workclientset.NewForConfig(b.hubKubeconfig)
		if err != nil {
			return nil, err
		}

		workClientSet.workV1 = kubeWorkClientSet.WorkV1()
		workClientSet.workV1alpha1 = kubeWorkClientSet.WorkV1alpha1()
		workClientSet.discoveryClient = kubeWorkClientSet.Discovery()
	}

	// override the workv1 client with cloud event MQTT client
	if b.mqttOptions != nil && b.mqttOptions.BrokerHost != "" {
		subClient, pubClient, err := b.mqttOptions.GetClients(ctx, b.source)
		if err != nil {
			return nil, err
		}

		hashGetter := statushash.NewManifestWorkStatusHashGetter()

		mqClient := mqclient.NewMessageQueueClient[*workv1.ManifestWork](
			b.source,
			subClient,
			pubClient,
			lister,
			hashGetter,
		)
		if b.clusterName != "" {
			mqClient.WithClusterName(b.clusterName)
		}

		for _, gvr := range b.eventTypes {
			if gvr == ManifestBundleGVR {
				decoder := decoder.NewManifestBundleDecoder(b.restMapper).WithClusterName(b.clusterName)
				encoder := encoder.NewManifestBundleEncoder()
				mqClient.WithEventDataHandler(gvr, encoder, decoder)
			}

			if gvr == ManifestGVR {
				decoder := decoder.NewManifestDecoder(b.restMapper).WithClusterName(b.clusterName)
				encoder := encoder.NewManifestEncoder()
				mqClient.WithEventDataHandler(gvr, encoder, decoder)
			}
		}

		watcher := watcher.NewManifestWorkWatcher()

		ctxGetter := mqtt.NewMQTTContextGetter()
		manifestWorkClient := NewCloudEventsManifestWorks(mqClient, ctxGetter, lister, watcher, b.eventTypes, b.source)
		workClientSet.workV1 = &workV1Client{cloudEventsManifestWorks: manifestWorkClient}

		go func() {
			if err := mqClient.Subscribe(ctx, receiver.NewManifestWorkHandler(watcher, lister)); err != nil {
				//TODO retry to connect the broker and send resync request
				klog.Errorf("failed to subscribe to %s, %v", b.mqttOptions.BrokerHost, err)
			}
		}()

	}

	return &WorkClientHolder{
		workClientSet: workClientSet,
		lister:        lister,
	}, nil
}

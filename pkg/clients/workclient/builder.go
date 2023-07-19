package workclient

import (
	"context"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"

	workclientset "open-cluster-management.io/api/client/work/clientset/versioned"
	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclient"
	"open-cluster-management.io/work/pkg/clients/workclient/decoder"
	"open-cluster-management.io/work/pkg/clients/workclient/encoder"
	"open-cluster-management.io/work/pkg/clients/workclient/lister"
	"open-cluster-management.io/work/pkg/clients/workclient/mqtt"
	"open-cluster-management.io/work/pkg/clients/workclient/receiver"
	"open-cluster-management.io/work/pkg/clients/workclient/statushash"
	"open-cluster-management.io/work/pkg/clients/workclient/watcher"
	"open-cluster-management.io/work/pkg/helper"
)

type WorkClientHolder struct {
	workClientSet workclientset.Interface
	lister        *lister.ManifestWorkLister
	hubHash       string
}

func (c *WorkClientHolder) GetWorkClientSet() workclientset.Interface {
	return c.workClientSet
}

func (c *WorkClientHolder) GetHubHash() string {
	return c.hubHash
}

// TODO holder may be able to create informer to hide the set store?
func (c *WorkClientHolder) SetStore(store cache.Store) {
	c.lister.SetStore(store)
}

type WorkClientBuilder struct {
	clusterName   string
	hubKubeconfig *rest.Config
	mqttOptions   *mqtt.MQTTClientOptions
}

func NewWorkClientBuilder() *WorkClientBuilder {
	return &WorkClientBuilder{}
}

func (b *WorkClientBuilder) WithClusterName(clusterName string) *WorkClientBuilder {
	b.clusterName = clusterName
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

func (b *WorkClientBuilder) NewWorkClientHolder(ctx context.Context) (*WorkClientHolder, error) {
	var hub string

	lister := &lister.ManifestWorkLister{}
	workClientSet := &workClientSet{}
	if b.hubKubeconfig != nil {
		kubeWorkClientSet, err := workclientset.NewForConfig(b.hubKubeconfig)
		if err != nil {
			return nil, err
		}

		hub = b.hubKubeconfig.Host
		workClientSet.workV1 = kubeWorkClientSet.WorkV1()
		workClientSet.workV1alpha1 = kubeWorkClientSet.WorkV1alpha1()
		workClientSet.discoveryClient = kubeWorkClientSet.Discovery()
	}

	// override the workv1 client with cloud event MQTT client
	if b.mqttOptions != nil && b.mqttOptions.BrokerHost != "" {
		hub = b.mqttOptions.BrokerHost
		subClient, pubClient, err := b.mqttOptions.GetClients(ctx, b.clusterName)
		if err != nil {
			return nil, err
		}

		decoder := decoder.NewManifestWorkDecoder()
		decoder.WithClusterName(b.clusterName)

		encoder := encoder.NewManifestWorkEncoder()
		hashGetter := statushash.NewManifestWorkStatusHashGetter()

		mqClient := mqclient.NewMessageQueueClient[*workv1.ManifestWork](
			subClient, pubClient,
			lister,
			decoder,
			encoder,
			hashGetter,
		)
		watcher := watcher.NewManifestWorkWatcher()

		manifestWorkClient := NewCloudEventsManifestWorks(mqClient, lister, watcher)
		workClientSet.workV1 = &workV1Client{cloudEventsManifestWorks: manifestWorkClient}
		receiver := receiver.NewManifestWorkReceiver(mqClient, watcher, lister)

		go func() {
			if err := mqClient.Subscribe(ctx); err != nil {
				//TODO retry to connect the broker and send resync request
				klog.Errorf("failed to subscribe to %s, %v", b.mqttOptions.BrokerHost, err)
			}
		}()

		go receiver.Start()
	}

	return &WorkClientHolder{
		workClientSet: workClientSet,
		hubHash:       helper.HubHash(hub),
		lister:        lister,
	}, nil
}

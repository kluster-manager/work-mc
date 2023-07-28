package mqtt

import (
	"context"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	cemqtt "github.com/cloudevents/sdk-go/protocol/mqtt_paho/v2"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/eclipse/paho.golang/paho"
	"github.com/spf13/pflag"

	"k8s.io/klog/v2"
)

// topics:
// clusters/<cluster-id>/manifests
// clusters/<cluster-id>/manifestsstatus
// resync/<cluster-id>/manifests
// resync/clusters/manifestsstatus
const (
	ManifestsTopic             = "clusters/+/manifests"
	ManifestsStatusTopic       = "clusters/+/manifestsstatus"
	ResyncManifestsTopic       = "resync/+/manifests"
	ResyncManifestsStatusTopic = "resync/+/manifestsstatus"
)

type MQTTClientOptions struct {
	BrokerHost            string // 127.0.0.1:1883
	Username              string
	Password              string
	KeepAlive             uint16
	ConnEstablishingRetry int
	PubQoS                int
	SubQoS                int
}

func NewMQTTClientOptions() *MQTTClientOptions {
	return &MQTTClientOptions{
		KeepAlive:             3600,
		ConnEstablishingRetry: 10,
	}
}

func (o *MQTTClientOptions) AddFlags(flags *pflag.FlagSet) {
	flags.StringVar(&o.BrokerHost, "mqtt-broker-host", o.BrokerHost, "The host of MQTT broker, e.g. tcp://127.0.0.1:1883")
	flags.StringVar(&o.Username, "mqtt-username", o.Username, "username")
	flags.StringVar(&o.Password, "mqtt-password", o.Password, "password")
	flags.Uint16Var(&o.KeepAlive, "mqtt-keep-alive", o.KeepAlive, "")
	flags.IntVar(&o.ConnEstablishingRetry, "mqtt-conn-establishing-retry", o.ConnEstablishingRetry, "")
	flags.IntVar(&o.SubQoS, "mqtt-sub-qos", o.SubQoS, "sub Qos")
	flags.IntVar(&o.PubQoS, "mqtt-response-qos", o.PubQoS, "response Qos")
}

// TODO need more arguments to build client id like hub hash, agent id and cluster name
func (o *MQTTClientOptions) GetClients(ctx context.Context, clusterName string) (subClient, pubClient cloudevents.Client, err error) {
	clientIDPrefix := "hub"
	if len(clusterName) != 0 {
		clientIDPrefix = clusterName
	}
	subClient, err = o.connect(ctx, clusterName, fmt.Sprintf("%s-sub-client", clientIDPrefix), o.SubQoS)
	if err != nil {
		return nil, nil, err
	}

	pubClient, err = o.connect(ctx, clusterName, fmt.Sprintf("%s-pub-client", clientIDPrefix), o.PubQoS)
	if err != nil {
		return nil, nil, err
	}

	return subClient, pubClient, nil
}

func (o *MQTTClientOptions) connect(ctx context.Context, clusterName, clientID string, qos int) (cloudevents.Client, error) {
	var conn net.Conn

	for i := 0; i <= o.ConnEstablishingRetry; i++ {
		var err error
		conn, err = net.Dial("tcp", o.BrokerHost)
		if err != nil {
			if i >= o.ConnEstablishingRetry {
				return nil, fmt.Errorf("failed to connect to MQTT broker %s, %v", o.BrokerHost, err)
			}

			klog.Warningf("Unable to connect to MQTT broker, %s, retrying", o.BrokerHost)
			time.Sleep(10 * time.Second)
			continue
		}

		break
	}

	cp := &paho.Connect{
		KeepAlive:  o.KeepAlive,
		ClientID:   clientID,
		CleanStart: true,
	}

	if len(o.Username) != 0 {
		cp.Username = o.Username
		cp.UsernameFlag = true
	}

	if len(o.Password) != 0 {
		cp.Password = []byte(o.Password)
		cp.PasswordFlag = true
	}

	cc := &paho.ClientConfig{
		Conn: conn,
	}

	// hub sub topics
	// clusters/+/manifestsstatus      receive the workload status from spoke
	// resync/+/manifests              response to send workload to a specified cluster
	// spoke sub topics
	// clusters/cluster1/manifests     receive the workload from hub
	// resync/clusters/manifestsstatus response to send workload status to hub
	subTopic := ManifestsStatusTopic
	resyncResponseTopic := ResyncManifestsTopic
	if len(clusterName) != 0 {
		subTopic = strings.Replace(ManifestsTopic, "+", clusterName, -1)
		resyncResponseTopic = strings.Replace(ResyncManifestsStatusTopic, "+", "clusters", -1)
	}

	p, err := cemqtt.New(ctx, cc, cp, "", []string{subTopic, resyncResponseTopic}, byte(qos), false)
	if err != nil {
		klog.Errorf("failed to create protocol: %v", err)
		return nil, fmt.Errorf("failed to create protocol: %v", err)
	}

	ceClient, err := cloudevents.NewClient(p)
	if err != nil {
		log.Fatalf("failed to create client, %v", err)
	}

	klog.Infof("Created cloudevents client with client ID %s that is connected to %s", clientID, o.BrokerHost)

	return ceClient, nil
}

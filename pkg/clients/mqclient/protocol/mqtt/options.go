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
// sources/+/clusters/+/spec
// sources/+/clusters/+/status
// sources/+/clusters/+/specresync
// sources/+/clusters/statusresync
const (
	ManifestsTopic             = "sources/+/clusters/+/spec"
	ManifestsStatusTopic       = "sources/+/clusters/+/status"
	ResyncManifestsTopic       = "sources/+/clusters/+/specresync"
	ResyncManifestsStatusTopic = "sources/+/clusters/statusresync"
)

type MQTTClientOptions struct {
	BrokerHost            string // 127.0.0.1:1883
	Username              string
	Password              string
	KeepAlive             uint16
	ConnEstablishingRetry int
	PubQoS                int
	SubQoS                int
	clusterName           string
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

func (o *MQTTClientOptions) SetClusterName(clusterName string) {
	o.clusterName = clusterName
}

func (o *MQTTClientOptions) GetClients(ctx context.Context, clientID string) (subClient, pubClient cloudevents.Client, err error) {
	subClient, err = o.connect(ctx, clientID, fmt.Sprintf("%s-sub-client", clientID), o.SubQoS)
	if err != nil {
		return nil, nil, err
	}

	pubClient, err = o.connect(ctx, clientID, fmt.Sprintf("%s-pub-client", clientID), o.PubQoS)
	if err != nil {
		return nil, nil, err
	}

	return subClient, pubClient, nil
}

func (o *MQTTClientOptions) connect(ctx context.Context, clientID, mqclientID string, qos int) (cloudevents.Client, error) {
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
		ClientID:   mqclientID,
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

	// hub sub topics:
	// - sources/<sourceHash>/clusters/+/status    receive the workload status from spoke clusters
	// - sources/+/clusters/+/specresync           receive the workload specresync request from spoke clusters
	subTopic := replaceNth(ManifestsStatusTopic, "+", clientID, 1)
	resyncResponseTopic := ResyncManifestsTopic
	if o.clusterName != "" {
		// spoke sub topics:
		// - sources/+/clusters/<clusterName>/spec    receive the workload spec from sources
		// - sources/+/clusters/statusresync          receive the workload statusresync request from sources
		subTopic = replaceNth(ManifestsTopic, "+", clientID, 2)
		resyncResponseTopic = ResyncManifestsStatusTopic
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

	klog.Infof("Created cloudevents client with client ID %s that is connected to %s", mqclientID, o.BrokerHost)

	return ceClient, nil
}

// Replace the nth occurrence of old in str by new.
func replaceNth(str, old, new string, n int) string {
	i := 0
	for m := 1; m <= n; m++ {
		x := strings.Index(str[i:], old)
		if x < 0 {
			break
		}
		i += x
		if m == n {
			return str[:i] + new + str[i+len(old):]
		}
		i += len(old)
	}
	return str
}

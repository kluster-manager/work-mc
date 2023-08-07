package mqtt

import (
	"context"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	cloudeventsmqtt "github.com/cloudevents/sdk-go/protocol/mqtt_paho/v2"
	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/eclipse/paho.golang/paho"
	"github.com/spf13/pflag"

	"k8s.io/klog/v2"
)

const (
	SpecTopic         = "sources/+/clusters/+/spec"
	StatusTopic       = "sources/+/clusters/+/status"
	SpecResyncTopic   = "sources/clusters/+/specresync"
	StatusResyncTopic = "sources/+/clusters/statusresync"
)

type MQTTClientOptions struct {
	BrokerHost            string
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
		PubQoS:                1,
		SubQoS:                1,
	}
}

func (o *MQTTClientOptions) AddFlags(flags *pflag.FlagSet) {
	flags.StringVar(&o.BrokerHost, "mqtt-broker-host", o.BrokerHost, "The host of MQTT broker, e.g. tcp://127.0.0.1:1883")
	flags.StringVar(&o.Username, "mqtt-username", o.Username, "username")
	flags.StringVar(&o.Password, "mqtt-password", o.Password, "password")
	flags.Uint16Var(&o.KeepAlive, "mqtt-keep-alive", o.KeepAlive, "")
	flags.IntVar(&o.ConnEstablishingRetry, "mqtt-conn-establishing-retry", o.ConnEstablishingRetry, "")
	flags.IntVar(&o.SubQoS, "mqtt-sub-qos", o.SubQoS, "The OoS for subscribe")
	flags.IntVar(&o.PubQoS, "mqtt-pub-qos", o.PubQoS, "The Qos for publish")
}

func (o *MQTTClientOptions) GetSourceClients(ctx context.Context, clientID string) (subClient, pubClient cloudevents.Client, err error) {
	subClient, err = o.connect(ctx, "", clientID, fmt.Sprintf("%s-sub-client", clientID), o.SubQoS)
	if err != nil {
		return nil, nil, err
	}

	pubClient, err = o.connect(ctx, "", clientID, fmt.Sprintf("%s-pub-client", clientID), o.PubQoS)
	if err != nil {
		return nil, nil, err
	}

	return subClient, pubClient, nil
}

func (o *MQTTClientOptions) GetAgentClients(ctx context.Context, clusterName, clientID string) (subClient, pubClient cloudevents.Client, err error) {
	subClient, err = o.connect(ctx, clusterName, clientID, fmt.Sprintf("%s-sub-client", clientID), o.SubQoS)
	if err != nil {
		return nil, nil, err
	}

	pubClient, err = o.connect(ctx, clusterName, clientID, fmt.Sprintf("%s-pub-client", clientID), o.PubQoS)
	if err != nil {
		return nil, nil, err
	}

	return subClient, pubClient, nil
}

func (o *MQTTClientOptions) connect(ctx context.Context, clusterName, clientID, mqclientID string, qos int) (cloudevents.Client, error) {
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

	// hub sub topics
	// - `sources/<source>/clusters/+/status` to receive the resources status from spoke clusters
	// - `sources/clusters/+/specresync` to receive the resources spec resync request from spoke clusters
	subTopic := strings.Replace(StatusTopic, "+", clientID, 1)
	resyncResponseTopic := SpecResyncTopic
	if len(clusterName) != 0 {
		// spoke sub topics
		// - `sources/+/clusters/<clusterName>/spec` to receive the resources spec from sources
		// - `sources/+/clusters/statusresync` to receive the resources status resync request from sources
		subTopic = replaceNth(SpecTopic, "+", clusterName, 2)
		resyncResponseTopic = StatusResyncTopic
	}

	p, err := cloudeventsmqtt.New(ctx, cc, cp, "", []string{subTopic, resyncResponseTopic}, byte(qos), false)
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

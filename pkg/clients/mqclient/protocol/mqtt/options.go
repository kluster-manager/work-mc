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
// sources/+/clusters/+/manifests
// sources/+/clusters/+/manifestsstatus
// sources/clusters/+/manifestsresync
// sources/+/clusters/manifestsstatusresync
const (
	ManifestsTopic             = "sources/+/clusters/+/manifests"
	ManifestsStatusTopic       = "sources/+/clusters/+/manifestsstatus"
	ResyncManifestsTopic       = "sources/clusters/+/manifestsresync"
	ResyncManifestsStatusTopic = "sources/+/clusters/manifestsstatusresync"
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
func (o *MQTTClientOptions) GetClients(ctx context.Context, clientID string, isAgent bool) (subClient, pubClient cloudevents.Client, err error) {
	subClient, err = o.connect(ctx, clientID, isAgent, true, o.SubQoS)
	if err != nil {
		return nil, nil, err
	}

	pubClient, err = o.connect(ctx, clientID, isAgent, false, o.PubQoS)
	if err != nil {
		return nil, nil, err
	}

	return subClient, pubClient, nil
}

func (o *MQTTClientOptions) connect(ctx context.Context, clientID string, isAgent, isSub bool, qos int) (cloudevents.Client, error) {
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

	mqclientID := fmt.Sprintf("%s-pub-client", clientID)
	if isSub {
		mqclientID = fmt.Sprintf("%s-sub-client", clientID)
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
	// - sources/sourceID/clusters/+/manifestsstatus    receive the workload status from spoke
	// - sources/clusters/+/manifestsresync             response to send workload status to hub
	subTopic := replaceNth(ManifestsStatusTopic, "+", clientID, 1)
	resyncResponseTopic := ResyncManifestsTopic
	if isAgent {
		// spoke sub topics:
		// - sources/+/clusters/agentID/manifests        receive the workload from hub
		// - sources/+/clusters/manifestsstatusresync    receive the workload status from spoke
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

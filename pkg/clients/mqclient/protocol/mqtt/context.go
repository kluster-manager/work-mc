package mqtt

import (
	"context"
	"fmt"
	"strings"

	cloudeventscontext "github.com/cloudevents/sdk-go/v2/context"
	"open-cluster-management.io/work/pkg/clients/mqclient"
)

type MQTTContextGetter struct {
	clientID string
}

func NewMQTTContextGetter(clentID string) *MQTTContextGetter {
	return &MQTTContextGetter{
		clientID: clentID,
	}
}

func (c *MQTTContextGetter) Context(ctx context.Context, clusterName, sourceID string, eventType mqclient.CloudEventType) context.Context {
	if eventType.Action == mqclient.ResyncRequestAction {
		switch eventType.SubResource {
		case mqclient.SubResourceSpec:
			// spoke publishes event to topic /sources/clusters/agentID/manifestsresync request
			// to get resoruces spec from a specified cluster
			return cloudeventscontext.WithTopic(ctx, strings.Replace(ResyncManifestsTopic, "+", c.clientID, -1))
		case mqclient.SubResourceStatus:
			// hub publishes event to topic sources/sourceID/clusters/+/manifestsstatusresync request to get resources status
			// from all clusters
			return cloudeventscontext.WithTopic(ctx, strings.Replace(ResyncManifestsStatusTopic, "+", c.clientID, -1))
		}
	}

	switch eventType.SubResource {
	case mqclient.SubResourceSpec:
		// hub publishes event to topic sources/sourceID/clusters/agentID/manifests
		// to send the resource spec to a specified cluster
		manifestsTopic := replaceNth(ManifestsTopic, "+", c.clientID, 1)
		return cloudeventscontext.WithTopic(ctx, strings.Replace(manifestsTopic, "+", fmt.Sprintf("%s-%s", clusterName, "work-agent"), -1))

	case mqclient.SubResourceStatus:
		// spoke publishes event to topic sources/sourceID/clusters/agentID/manifestsstatus
		// to send the resource status to a specified cluster
		manifestsStatusTopic := replaceNth(ManifestsStatusTopic, "+", c.clientID, 2)
		return cloudeventscontext.WithTopic(ctx, strings.Replace(manifestsStatusTopic, "+", sourceID, -1))
	}
	return ctx
}

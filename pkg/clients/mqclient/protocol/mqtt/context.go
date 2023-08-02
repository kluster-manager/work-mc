package mqtt

import (
	"context"
	"strings"

	cloudeventscontext "github.com/cloudevents/sdk-go/v2/context"
	"open-cluster-management.io/work/pkg/clients/mqclient"
)

type MQTTContextGetter struct{}

func NewMQTTContextGetter() *MQTTContextGetter {
	return &MQTTContextGetter{}
}

func (c *MQTTContextGetter) Context(ctx context.Context, clusterName, source string, eventType mqclient.CloudEventType) context.Context {
	if eventType.Action == mqclient.ResyncRequestAction {
		switch eventType.SubResource {
		case mqclient.SubResourceSpec:
			// spoke publishes event to topic `sources/clusters/<clusterName>/specresync` to request to get resources
			// spec from all sources
			return cloudeventscontext.WithTopic(ctx, strings.Replace(SpecResyncTopic, "+", clusterName, -1))
		case mqclient.SubResourceStatus:
			// hub publishes event to topic `sources/<source>/clusters/statusresync` to request to get resources
			// status from all clusters
			return cloudeventscontext.WithTopic(ctx, strings.Replace(StatusResyncTopic, "+", source, -1))
		}
	}

	switch eventType.SubResource {
	case mqclient.SubResourceSpec:
		// hub publishes event to topic `sources/<source>/clusters/<clusterName>/spec` to send the resource spec to a
		// specified cluster
		specTopic := strings.Replace(SpecTopic, "+", source, 1)
		return cloudeventscontext.WithTopic(ctx, strings.Replace(specTopic, "+", clusterName, -1))

	case mqclient.SubResourceStatus:
		// spoke publishes event to topic `sources/<source>/clusters/<clusterName>/status` to send the resource status
		// from a specified cluster
		statusTopic := strings.Replace(StatusTopic, "+", source, 1)
		return cloudeventscontext.WithTopic(ctx, strings.Replace(statusTopic, "+", clusterName, -1))
	}

	return ctx
}

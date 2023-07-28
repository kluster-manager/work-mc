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

func (*MQTTContextGetter) Context(ctx context.Context, clusterName string, eventType mqclient.CloudEventType) context.Context {
	if eventType.Action == mqclient.ResyncRequestAction {
		switch eventType.SubResource {
		case mqclient.SubResourceSpec:
			// spoke publishes event to topic resync/<cluster-id>/manifests request to get resoruces spec from a
			// specified cluster
			return cloudeventscontext.WithTopic(ctx, strings.Replace(ResyncManifestsTopic, "+", clusterName, -1))
		case mqclient.SubResourceStatus:
			// hub publishes event to topic resync/clusters/manifestsstatus request to get resources status
			// from all clusters
			return cloudeventscontext.WithTopic(ctx, strings.Replace(ResyncManifestsStatusTopic, "+", clusterName, -1))
		}
	}

	switch eventType.SubResource {
	case mqclient.SubResourceSpec:
		// hub publishes event to topic clusters/<cluster-id>/manifests send the resource spec to a specified cluster
		return cloudeventscontext.WithTopic(ctx, strings.Replace(ManifestsTopic, "+", clusterName, -1))
	case mqclient.SubResourceStatus:
		// spoke publishes event to topic clusters/<cluster-id>/manifestsstatus send the resource status to a specified cluster
		return cloudeventscontext.WithTopic(ctx, strings.Replace(ManifestsStatusTopic, "+", clusterName, -1))
	}
	return ctx
}

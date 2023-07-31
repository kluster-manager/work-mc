package mqtt

import (
	"context"
	"strings"

	cloudeventscontext "github.com/cloudevents/sdk-go/v2/context"
	"open-cluster-management.io/work/pkg/clients/mqclient"
)

type MQTTContextGetter struct {
	clusterName string
	sourceHash  string
}

func NewMQTTContextGetter(clusterName, sourceHash string) *MQTTContextGetter {
	return &MQTTContextGetter{
		clusterName: clusterName,
		sourceHash:  sourceHash,
	}
}

func (c *MQTTContextGetter) Context(ctx context.Context, clusterName, sourceHash string, eventType mqclient.CloudEventType) context.Context {
	if clusterName == "" {
		clusterName = c.clusterName
	}
	if sourceHash == "" {
		sourceHash = c.sourceHash
	}

	if eventType.Action == mqclient.ResyncRequestAction {
		switch eventType.SubResource {
		case mqclient.SubResourceSpec:
			// spoke publishes event to topic /sources/all/clusters/<clusterName>/specresync request
			// to get resources spec from all sources
			resyncManifestsTopic := replaceNth(ResyncManifestsTopic, "+", "all", 1)
			return cloudeventscontext.WithTopic(ctx, strings.Replace(resyncManifestsTopic, "+", clusterName, -1))
		case mqclient.SubResourceStatus:
			// hub publishes event to topic sources/<sourceHash>/clusters/statusresync request to get resources status
			// from all clusters
			return cloudeventscontext.WithTopic(ctx, strings.Replace(ResyncManifestsStatusTopic, "+", sourceHash, -1))
		}
	}

	switch eventType.SubResource {
	case mqclient.SubResourceSpec:
		// hub publishes event to topic sources/<sourceHash>/clusters/<clusterName>/spec
		// to send the resource spec to a specified cluster
		manifestsTopic := replaceNth(ManifestsTopic, "+", sourceHash, 1)
		return cloudeventscontext.WithTopic(ctx, strings.Replace(manifestsTopic, "+", clusterName, -1))

	case mqclient.SubResourceStatus:
		// spoke publishes event to topic sources/<sourceHash>/clusters/<clusterName>/status
		// to send the resource status to a specified cluster
		manifestsStatusTopic := replaceNth(ManifestsStatusTopic, "+", clusterName, 2)
		return cloudeventscontext.WithTopic(ctx, strings.Replace(manifestsStatusTopic, "+", sourceHash, -1))
	}

	return ctx
}

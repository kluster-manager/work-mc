package protocol

import (
	"context"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	"open-cluster-management.io/work/pkg/clients/cloudevent/eventtype"
	"open-cluster-management.io/work/pkg/clients/cloudevent/protocol/mqtt"
)

type ContextGetter interface {
	Context(ctx context.Context, clusterName, source string, eventType eventtype.CloudEventType) context.Context
	ResyncRespContext(ctx context.Context, source, clusterName string, evt *cloudevents.Event) context.Context
	SetProtocolExtension(ctx context.Context, source, clusterName string, evt *cloudevents.Event)
}

var _ ContextGetter = mqtt.NewMQTTContext()

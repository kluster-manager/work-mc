package protocol

import (
	"context"

	"open-cluster-management.io/work/pkg/clients/mqclient"
)

type ContextGetter interface {
	Context(ctx context.Context, clusterName, source string, eventType mqclient.CloudEventType) context.Context
}

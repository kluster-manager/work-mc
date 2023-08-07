package cloudevent

import (
	"context"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"open-cluster-management.io/work/pkg/clients/cloudevent/eventtype"
)

const (
	ClusterAll = ""
	SourceAll  = ""
)

type ResourceEventType string

const (
	Added          ResourceEventType = "ADDED"
	Modified       ResourceEventType = "MODIFIED"
	StatusModified ResourceEventType = "STATUSMODIFIED"
	Deleted        ResourceEventType = "DELETED"
)

type ResourceHandler[T ResourceObject] func(event ResourceEventType, resource T) error

type ResourceObject interface {
	GetUID() types.UID
	GetResourceVersion() string
	GetDeletionTimestamp() *metav1.Time
	SetDeletionTimestamp(timestamp *metav1.Time)
}

type Lister[T ResourceObject] interface {
	List(source, clusterName string) ([]T, error)
}

type Codec[T ResourceObject] interface {
	Encode(source string, eventType eventtype.CloudEventType, obj T) (*cloudevents.Event, error)
	Decode(*cloudevents.Event) (T, error)
}

type StatusHashGetter[T ResourceObject] interface {
	Get(T) (string, error)
}

type MessageQueueInterface[T ResourceObject] interface {
	Resync(ctx context.Context, eventType eventtype.CloudEventType) error
	Publish(ctx context.Context, eventType eventtype.CloudEventType, obj T) error
	Subscribe(ctx context.Context, handlers ...ResourceHandler[T]) error
}

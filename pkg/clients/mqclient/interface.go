package mqclient

import (
	"context"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type EventType string

const (
	Added          EventType = "ADDED"
	Modified       EventType = "MODIFIED"
	StatusModified EventType = "STATUSMODIFIED"
	Deleted        EventType = "DELETED"
)

type ResourceHandler[T ManifestObject] func(evnet EventType, resource T) error

type ManifestObject interface {
	GetUID() types.UID
	GetResourceVersion() string
	GetDeletionTimestamp() *metav1.Time
	SetDeletionTimestamp(timestamp *metav1.Time)
}

type Event[T ManifestObject] struct {
	Type   EventType
	Object T
}

type Lister[T ManifestObject] interface {
	List(source, clusterName string) ([]T, error)
}

type Encoder[T ManifestObject] interface {
	EncodeSpec(eventType, source string, obj T) (*cloudevents.Event, error)
	EncodeStatus(eventType, source string, obj T) (*cloudevents.Event, error)
}

type Decoder[T ManifestObject] interface {
	DecodeSpec(*cloudevents.Event) (T, error)
	DecodeStatus(*cloudevents.Event) (T, error)
}

type StatusHashGetter[T ManifestObject] interface {
	Get(T) (string, error)
}

type MessageQueueInterface[T ManifestObject] interface {
	GetSourceHash() string
	GetClusterName() string
	Resync(ctx context.Context, eventType CloudEventType) error
	Publish(ctx context.Context, eventType CloudEventType, obj T) error
	Subscribe(ctx context.Context, handlers ...ResourceHandler[T]) error
}

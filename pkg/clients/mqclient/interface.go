package mqclient

import (
	"context"

	cloudevents "github.com/cloudevents/sdk-go/v2"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	ManifestsSource             = "clusters/+/manifests"
	ManifestsStatusSource       = "clusters/+/manifestsstatus"
	ResyncManifestsSource       = "resync/+/manifests"
	ResyncManifestsStatusSource = "resync/+/manifestsstatus"
)

type EventType string

const (
	Added          EventType = "ADDED"
	Modified       EventType = "MODIFIED"
	StatusModified EventType = "STATUSMODIFIED"
	Deleted        EventType = "DELETED"
)

type ManifestObject interface {
	GetUID() types.UID
	GetResourceVersion() string
	GetNamespace() string
	GetDeletionTimestamp() *metav1.Time
	SetDeletionTimestamp(timestamp *metav1.Time)
}

type Event[T ManifestObject] struct {
	Type   EventType
	Object T
}

type Lister[T ManifestObject] interface {
	List() []T
}

type Encoder[T ManifestObject] interface {
	EncodeManifest(eventType, source string, obj T) (*cloudevents.Event, error)
	EncodeManifestStatus(eventType, source string, obj T) (*cloudevents.Event, error)
}

type Decoder[T ManifestObject] interface {
	DecodeManifest(*cloudevents.Event) (T, error)
	DecodeManifestStatus(*cloudevents.Event) (T, error)
}

type StatusHashGetter[T ManifestObject] interface {
	Get(T) (string, error)
}

type MessageQueueInterface[T ManifestObject] interface {
	Resync(ctx context.Context, source string) error
	Publish(ctx context.Context, eventType, source string, obj T) error
	Subscribe(ctx context.Context) error
	SubscriptionResultChan() <-chan Event[T]
}

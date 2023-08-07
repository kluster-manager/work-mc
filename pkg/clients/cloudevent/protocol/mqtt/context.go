package mqtt

import (
	"context"
	"fmt"
	"strings"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	cloudeventscontext "github.com/cloudevents/sdk-go/v2/context"

	"k8s.io/klog/v2"

	"open-cluster-management.io/work/pkg/clients/cloudevent/eventtype"
)

const resyncRespTopicKey = "resyncresptopic"

type MQTTContext struct{}

func NewMQTTContext() *MQTTContext {
	return &MQTTContext{}
}

func (c *MQTTContext) Context(ctx context.Context, source, clusterName string, eventType eventtype.CloudEventType) context.Context {
	if eventType.Action == eventtype.ResyncRequestAction {
		switch eventType.SubResource {
		case eventtype.SubResourceSpec:
			// spoke publishes event to topic `sources/clusters/<clusterName>/specresync` to request to get resources
			// spec from all sources
			return cloudeventscontext.WithTopic(ctx, strings.Replace(SpecResyncTopic, "+", clusterName, -1))
		case eventtype.SubResourceStatus:
			// hub publishes event to topic `sources/<source>/clusters/statusresync` to request to get resources
			// status from all clusters
			return cloudeventscontext.WithTopic(ctx, strings.Replace(StatusResyncTopic, "+", source, -1))
		}
	}

	switch eventType.SubResource {
	case eventtype.SubResourceSpec:
		// hub publishes event to topic `sources/<source>/clusters/<clusterName>/spec` to send the resource spec to a
		// specified cluster
		specTopic := strings.Replace(SpecTopic, "+", source, 1)
		return cloudeventscontext.WithTopic(ctx, strings.Replace(specTopic, "+", clusterName, -1))

	case eventtype.SubResourceStatus:
		// spoke publishes event to topic `sources/<source>/clusters/<clusterName>/status` to send the resource status
		// from a specified cluster
		statusTopic := strings.Replace(StatusTopic, "+", source, 1)
		return cloudeventscontext.WithTopic(ctx, strings.Replace(statusTopic, "+", clusterName, -1))
	}

	return ctx
}

func (c *MQTTContext) ResyncRespContext(ctx context.Context, source, clusterName string, evt *cloudevents.Event) context.Context {
	resyncRespTopic, err := evt.Context.GetExtension(resyncRespTopicKey)
	if err != nil {
		klog.Warningf("the %s is not found, %v", err)
		return ctx
	}

	eventType, err := eventtype.ParseCloudEventType(evt.Context.GetType())
	if err != nil {
		klog.Warningf("failed to parse cloud event type, %v", err)
		return ctx
	}

	switch eventType.SubResource {
	case eventtype.SubResourceSpec:
		return cloudeventscontext.WithTopic(ctx, strings.Replace(fmt.Sprintf("%s", resyncRespTopic), "+", source, -1))
	case eventtype.SubResourceStatus:
		return cloudeventscontext.WithTopic(ctx, strings.Replace(fmt.Sprintf("%s", resyncRespTopic), "+", clusterName, -1))
	default:
		klog.Errorf("unsupported event type %s", eventType)
		return ctx
	}
}

func (c *MQTTContext) SetProtocolExtension(ctx context.Context, source, clusterName string, evt *cloudevents.Event) {
	eventType, err := eventtype.ParseCloudEventType(evt.Context.GetType())
	if err != nil {
		klog.Warningf("failed to parse cloud event type, %v", err)
		return
	}

	switch eventType.SubResource {
	case eventtype.SubResourceSpec:
		if len(cloudeventscontext.TopicFrom(ctx)) != 0 {
			evt.SetExtension(resyncRespTopicKey, fmt.Sprintf("sources/+/clusters/%s/spec", clusterName))
		}
	case eventtype.SubResourceStatus:
		if len(cloudeventscontext.TopicFrom(ctx)) != 0 {
			evt.SetExtension(resyncRespTopicKey, fmt.Sprintf("sources/%s/clusters/+/status", source))
		}
	default:
		klog.Errorf("unsupported event type %s", eventType)
		return
	}
}

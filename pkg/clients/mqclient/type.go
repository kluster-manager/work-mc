package mqclient

import (
	"fmt"
	"strings"
)

const (
	SubResourceSpec   = "spec"
	SubResourceStatus = "status"
)

const (
	CreateRequestAction  = "create_request"
	UpdateRequestAction  = "update_request"
	DeleteRequestAction  = "delete_request"
	ResyncRequestAction  = "resync_request"
	ResyncResponseAction = "resync_response"
)

type GroupVersionResource struct {
	Group    string
	Version  string
	Resource string
}

type CloudEventType struct {
	GroupVersionResource
	SubResource string
	Action      string
}

func (t *CloudEventType) String() string {
	return fmt.Sprintf("%s.%s.%s.%s.%s", t.Group, t.Version, t.Resource, t.SubResource, t.Action)
}

func ParseCloudEventType(eventType string) (*CloudEventType, error) {
	types := strings.Split(eventType, ".")
	if len(types) != 5 {
		return nil, fmt.Errorf("bad format for eventType")
	}

	// TODO do more validate

	return &CloudEventType{
		GroupVersionResource: GroupVersionResource{
			Group:    types[0],
			Version:  types[1],
			Resource: types[2],
		},
		SubResource: types[3],
		Action:      types[4],
	}, nil
}

package eventtype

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

func (gvr *GroupVersionResource) String() string {
	return fmt.Sprintf("%s.%s.%s", gvr.Group, gvr.Version, gvr.Resource)
}

type CloudEventType struct {
	GroupVersionResource
	SubResource string
	Action      string
}

func (t *CloudEventType) String() string {
	return fmt.Sprintf("%s.%s.%s", t.GroupVersionResource.String(), t.SubResource, t.Action)
}

func ParseCloudEventType(eventType string) (*CloudEventType, error) {
	types := strings.Split(eventType, ".")
	length := len(types)
	if length < 5 {
		return nil, fmt.Errorf("bad format for eventType")
	}

	// TODO do more validate

	return &CloudEventType{
		GroupVersionResource: GroupVersionResource{
			Group:    strings.Join(types[0:length-4], "."),
			Version:  types[length-4],
			Resource: types[length-3],
		},
		SubResource: types[length-2],
		Action:      types[length-1],
	}, nil
}

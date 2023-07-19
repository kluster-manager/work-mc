package workclient

import (
	"k8s.io/client-go/rest"
	workclientsetv1 "open-cluster-management.io/api/client/work/clientset/versioned/typed/work/v1"
)

type workV1Client struct {
	cloudEventsManifestWorks *CloudEventsManifestWorks
}

// a workv1client wrapper
var _ workclientsetv1.WorkV1Interface = &workV1Client{}

func (c *workV1Client) AppliedManifestWorks() workclientsetv1.AppliedManifestWorkInterface {
	// TODO panic here?
	return nil
}

func (c *workV1Client) ManifestWorks(namespace string) workclientsetv1.ManifestWorkInterface {
	c.cloudEventsManifestWorks.SetNamespace(namespace)
	return c.cloudEventsManifestWorks
}

func (c *workV1Client) RESTClient() rest.Interface {
	// TODO panic here?
	return nil
}

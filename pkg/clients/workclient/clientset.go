package workclient

import (
	discovery "k8s.io/client-go/discovery"

	workclientset "open-cluster-management.io/api/client/work/clientset/versioned"
	workclientsetv1 "open-cluster-management.io/api/client/work/clientset/versioned/typed/work/v1"
	workclientsetv1alpha1 "open-cluster-management.io/api/client/work/clientset/versioned/typed/work/v1alpha1"
)

type workClientSet struct {
	discoveryClient discovery.DiscoveryInterface
	workV1          workclientsetv1.WorkV1Interface
	workV1alpha1    workclientsetv1alpha1.WorkV1alpha1Interface
}

// a workclientset wrapper
var _ workclientset.Interface = &workClientSet{}

func (c *workClientSet) WorkV1() workclientsetv1.WorkV1Interface {
	return c.workV1
}

func (c *workClientSet) WorkV1alpha1() workclientsetv1alpha1.WorkV1alpha1Interface {
	return c.workV1alpha1
}

func (c *workClientSet) Discovery() discovery.DiscoveryInterface {
	return c.discoveryClient
}

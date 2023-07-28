package hub

import (
	"context"
	"os"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/openshift/library-go/pkg/controller/controllercmd"
	"github.com/spf13/cobra"

	clusterclientset "open-cluster-management.io/api/client/cluster/clientset/versioned"
	clusterinformers "open-cluster-management.io/api/client/cluster/informers/externalversions"
	workinformers "open-cluster-management.io/api/client/work/informers/externalversions"
	"open-cluster-management.io/work/pkg/clients/mqclient/protocol/mqtt"
	"open-cluster-management.io/work/pkg/clients/workclient"
	"open-cluster-management.io/work/pkg/helper"
	"open-cluster-management.io/work/pkg/hub/controllers/manifestworkreplicasetcontroller"
)

// WorkHubManagerOptions defines the flags for workload hub manager
type WorkHubManagerOptions struct {
	mqttOptions *mqtt.MQTTClientOptions
}

// NewWorkHubManagerOptions returns the flags with default value set
func NewWorkHubManagerOptions() *WorkHubManagerOptions {
	return &WorkHubManagerOptions{
		mqttOptions: mqtt.NewMQTTClientOptions(),
	}
}

// AddFlags register and binds the default flags
func (o *WorkHubManagerOptions) AddFlags(cmd *cobra.Command) {
	flags := cmd.Flags()
	o.mqttOptions.AddFlags(flags)
}

// RunWorkHubManager starts the controllers on hub.
func (o *WorkHubManagerOptions) RunWorkHubManager(ctx context.Context, controllerContext *controllercmd.ControllerContext) error {
	// TODO get source id
	hubHash := helper.HubHash(controllerContext.KubeConfig.Host)
	hubWorkClientBuilder := workclient.NewWorkClientBuilder().
		WithSource("manifestworkreplicaset-controller").
		WithHubHash(string(hubHash[:8])).
		WithHubKubeConfig(controllerContext.KubeConfig).
		WithMQTTOptions(o.mqttOptions)

	enableManifestBundle := os.Getenv("ENABLE_MANIFEST_BUNDLE_EVENT")
	if enableManifestBundle == "true" || enableManifestBundle == "yes" {
		hubWorkClientBuilder = hubWorkClientBuilder.WithCloudEventTypes(workclient.ManifestBundleGVR)
	} else {
		hubWorkClientBuilder = hubWorkClientBuilder.WithCloudEventTypes(workclient.ManifestGVR)
	}

	hubWorkClientHolder, err := hubWorkClientBuilder.NewWorkClientHolder(ctx)
	if err != nil {
		return err
	}

	hubWorkClientSet := hubWorkClientHolder.GetWorkClientSet()

	hubClusterClient, err := clusterclientset.NewForConfig(controllerContext.KubeConfig)
	if err != nil {
		return err
	}

	clusterInformerFactory := clusterinformers.NewSharedInformerFactory(hubClusterClient, 30*time.Minute)
	workInformerFactory := workinformers.NewSharedInformerFactory(hubWorkClientSet, 30*time.Minute)

	// we need a separated filtered manifestwork informers so we only watch the manifestworks that manifestworkreplicaset cares.
	// This could reduce a lot of memory consumptions
	manifestWorkInformerFactory := workinformers.NewSharedInformerFactoryWithOptions(hubWorkClientSet, 30*time.Minute, workinformers.WithTweakListOptions(
		func(listOptions *metav1.ListOptions) {
			selector := &metav1.LabelSelector{
				MatchExpressions: []metav1.LabelSelectorRequirement{
					{
						Key:      manifestworkreplicasetcontroller.ManifestWorkReplicaSetControllerNameLabelKey,
						Operator: metav1.LabelSelectorOpExists,
					},
				},
			}
			listOptions.LabelSelector = metav1.FormatLabelSelector(selector)
		},
	))

	workInformer := manifestWorkInformerFactory.Work().V1().ManifestWorks()
	hubWorkClientHolder.SetStore(workInformer.Informer().GetStore())

	manifestWorkReplicaSetController := manifestworkreplicasetcontroller.NewManifestWorkReplicaSetController(
		controllerContext.EventRecorder,
		hubWorkClientSet,
		workInformerFactory.Work().V1alpha1().ManifestWorkReplicaSets(),
		workInformer,
		clusterInformerFactory.Cluster().V1beta1().Placements(),
		clusterInformerFactory.Cluster().V1beta1().PlacementDecisions(),
	)

	go clusterInformerFactory.Start(ctx.Done())
	go workInformerFactory.Start(ctx.Done())
	go manifestWorkInformerFactory.Start(ctx.Done())

	go manifestWorkReplicaSetController.Run(ctx, 5)

	<-ctx.Done()
	return nil
}

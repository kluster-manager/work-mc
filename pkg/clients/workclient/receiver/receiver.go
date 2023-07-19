package receiver

import (
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/klog/v2"

	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclient"
	"open-cluster-management.io/work/pkg/clients/mqclient/payload"
	"open-cluster-management.io/work/pkg/clients/workclient/lister"
	"open-cluster-management.io/work/pkg/clients/workclient/watcher"
	"open-cluster-management.io/work/pkg/spoke/controllers"
)

type ManifestWorkReceiver struct {
	mqClient mqclient.MessageQueueInterface[*workv1.ManifestWork]
	watcher  *watcher.ManifestWorkWatcher
	lister   *lister.ManifestWorkLister
}

func NewManifestWorkReceiver(mqClient mqclient.MessageQueueInterface[*workv1.ManifestWork],
	watcher *watcher.ManifestWorkWatcher,
	lister *lister.ManifestWorkLister) *ManifestWorkReceiver {
	return &ManifestWorkReceiver{
		mqClient: mqClient,
		watcher:  watcher,
		lister:   lister,
	}
}

func (r *ManifestWorkReceiver) Start() {
	for evt := range r.mqClient.SubscriptionResultChan() {
		resourceType := evt.Type
		switch resourceType {
		case "manifests":
			r.receiveManifest(evt.Object)
		case "manifestsstatus":
			r.receiveManifestStatus(evt.Object)
		default:
			klog.Warningf("unsupported resoure type %s", resourceType)
		}
	}
}

func (r *ManifestWorkReceiver) receiveManifest(work *workv1.ManifestWork) {
	lastWork, exists, err := r.lister.GetByKey(work.Namespace, work.Name)
	if err != nil {
		klog.Warningf("failed to get the work from cache %v, ignore", err)
		return
	}

	if !exists {
		work.CreationTimestamp = metav1.Now()
		r.watcher.Receive(watch.Event{Type: watch.Added, Object: work})
		return
	}

	if !work.DeletionTimestamp.IsZero() {
		klog.Infof("The work %s is deleting", work.UID)
		work.Generation = lastWork.Generation + 1
		work.Spec = lastWork.Spec
	}

	if work.Generation <= lastWork.Generation {
		klog.Infof("The work %s generation %d is less than or equal to cached generation %d, ignore",
			work.UID, work.Generation, lastWork.Generation)
		return
	}

	// set required fields back
	work.CreationTimestamp = lastWork.CreationTimestamp
	work.Labels = lastWork.Labels
	work.Annotations = lastWork.Annotations
	work.Finalizers = lastWork.Finalizers
	work.Status = lastWork.Status

	r.watcher.Receive(watch.Event{Type: watch.Modified, Object: work})
}

func (r *ManifestWorkReceiver) receiveManifestStatus(work *workv1.ManifestWork) {
	lastWork := r.lister.GetWork(work.UID)
	if lastWork == nil {
		klog.Infof("The work %s is not found from cache, ignore", work.UID)
		return
	}

	if work.Generation < lastWork.Generation {
		klog.Infof("The work %s generation %d is less than cached generation %d, ignore",
			work.UID, work.Generation, lastWork.Generation)
		return
	}

	work.Name = lastWork.Name
	work.Namespace = lastWork.Namespace
	work.Labels = lastWork.Labels
	work.Annotations = lastWork.Annotations
	work.DeletionTimestamp = lastWork.DeletionTimestamp
	work.Spec = lastWork.Spec

	if meta.IsStatusConditionTrue(work.Status.Conditions, payload.ManifestDeleted) {
		work.Finalizers = []string{}
		klog.Infof("Deleting manifestwork %s/%s", work.Namespace, work.Name)
		r.watcher.Receive(watch.Event{Type: watch.Deleted, Object: work})
		return
	}

	// no status change
	if equality.Semantic.DeepEqual(lastWork.Status, work.Status) {
		return
	}

	// the work is handled by agent, we make sure the fainlizer here
	work.Finalizers = []string{controllers.ManifestWorkFinalizer}
	r.watcher.Receive(watch.Event{Type: watch.Modified, Object: work})
}

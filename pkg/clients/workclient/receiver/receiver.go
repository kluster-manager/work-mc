package receiver

import (
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/klog/v2"

	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclient"
	"open-cluster-management.io/work/pkg/clients/workclient/lister"
	"open-cluster-management.io/work/pkg/clients/workclient/payload"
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
		eventType := evt.Type
		switch eventType {
		case mqclient.Added:
			r.createManifestWork(evt.Object)
		case mqclient.Modified:
			r.updateManifestWork(evt.Object)
		case mqclient.StatusModified:
			r.updateManifestWorkStatus(evt.Object)
		case mqclient.Deleted:
			r.deleteManifestWork(evt.Object)
		default:
			klog.Warningf("unsupported evnet type %s", eventType)
		}
	}
}

func (r *ManifestWorkReceiver) createManifestWork(work *workv1.ManifestWork) {
	work.CreationTimestamp = metav1.Now()
	r.watcher.Receive(watch.Event{Type: watch.Added, Object: work})
}

func (r *ManifestWorkReceiver) updateManifestWork(work *workv1.ManifestWork) {
	lastWork := r.lister.GetWork(work.UID)
	if lastWork == nil {
		return
	}

	if work.Generation <= lastWork.Generation {
		klog.Infof("The work %s generation %d is less than or equal to cached generation %d, ignore",
			work.UID, work.Generation, lastWork.Generation)
		return
	}

	// restore the fields that are maintained by local agent
	work.Labels = lastWork.Labels
	work.Annotations = lastWork.Annotations
	work.Finalizers = lastWork.Finalizers
	work.CreationTimestamp = lastWork.CreationTimestamp
	work.Status = lastWork.Status

	r.watcher.Receive(watch.Event{Type: watch.Modified, Object: work})
}

func (r *ManifestWorkReceiver) updateManifestWorkStatus(work *workv1.ManifestWork) {
	lastWork := r.lister.GetWork(work.UID)
	if lastWork == nil {
		return
	}

	if work.Generation < lastWork.Generation {
		klog.Infof("The work %s generation %d is less than cached generation %d, ignore",
			work.UID, work.Generation, lastWork.Generation)
		return
	}

	// no status change
	if equality.Semantic.DeepEqual(lastWork.Status, work.Status) {
		return
	}

	// restore the fields that are maintained by local agent
	work.Name = lastWork.Name
	work.Namespace = lastWork.Namespace
	work.Labels = lastWork.Labels
	work.Annotations = lastWork.Annotations
	work.DeletionTimestamp = lastWork.DeletionTimestamp
	work.Spec = lastWork.Spec

	if meta.IsStatusConditionTrue(work.Status.Conditions, payload.ManifestDeleted) {
		work.Finalizers = []string{}
		r.watcher.Receive(watch.Event{Type: watch.Deleted, Object: work})
		return
	}

	// the work is handled by agent, we make sure the fainlizer here
	work.Finalizers = []string{controllers.ManifestWorkFinalizer}
	r.watcher.Receive(watch.Event{Type: watch.Modified, Object: work})
}

func (r *ManifestWorkReceiver) deleteManifestWork(work *workv1.ManifestWork) {
	lastWork := r.lister.GetWork(work.UID)
	if lastWork == nil {
		return
	}

	// the manifest work is deleted by hub, we just restore the fields that are maintained by local agent here
	work.Labels = lastWork.Labels
	work.Annotations = lastWork.Annotations
	work.Finalizers = lastWork.Finalizers
	work.CreationTimestamp = lastWork.CreationTimestamp
	work.Spec = lastWork.Spec
	work.Status = lastWork.Status

	r.watcher.Receive(watch.Event{Type: watch.Modified, Object: work})
}

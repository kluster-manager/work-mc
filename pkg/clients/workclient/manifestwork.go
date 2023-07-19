package workclient

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	jsonpatch "github.com/evanphx/json-patch"
	"github.com/google/uuid"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/strategicpatch"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/klog/v2"

	workv1client "open-cluster-management.io/api/client/work/clientset/versioned/typed/work/v1"
	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclient"
	"open-cluster-management.io/work/pkg/clients/mqclient/payload"
	"open-cluster-management.io/work/pkg/clients/workclient/lister"
	"open-cluster-management.io/work/pkg/clients/workclient/watcher"
)

const (
	createRequest       = "io.open-cluster-management.v1.manifestwork.create_request"
	deleteRequest       = "io.open-cluster-management.v1.manifestwork.delete_request"
	specUpdateRequest   = "io.open-cluster-management.v1.manifestwork.update_request"
	statusUpdateRequest = "io.open-cluster-management.v1.manifestwork.status.update_request"
)

var manifestWorkGR = schema.GroupResource{Group: workv1.GroupName, Resource: "manifestworks"}

// pub topics
// hub:   clusters/+/manifests send the workload to a specified cluster
// spoke: clusters/cluster1/status  send the workload status to a specified cluster

type CloudEventsManifestWorks struct {
	mqClient  mqclient.MessageQueueInterface[*workv1.ManifestWork]
	lister    *lister.ManifestWorkLister
	watcher   *watcher.ManifestWorkWatcher
	namespace string
}

var _ workv1client.ManifestWorkInterface = &CloudEventsManifestWorks{}

func NewCloudEventsManifestWorks(mqClient mqclient.MessageQueueInterface[*workv1.ManifestWork], lister *lister.ManifestWorkLister, watcher *watcher.ManifestWorkWatcher) *CloudEventsManifestWorks {
	return &CloudEventsManifestWorks{
		mqClient: mqClient,
		lister:   lister,
		watcher:  watcher,
	}
}

func (mw *CloudEventsManifestWorks) SetNamespace(namespace string) {
	mw.namespace = namespace
}

func (mw *CloudEventsManifestWorks) Create(ctx context.Context, manifestWork *workv1.ManifestWork, opts metav1.CreateOptions) (*workv1.ManifestWork, error) {
	_, exists, err := mw.lister.GetByKey(mw.namespace, manifestWork.Name)
	if err != nil {
		return nil, err
	}

	if exists {
		return nil, errors.NewAlreadyExists(manifestWorkGR, manifestWork.Name)
	}

	resourceVersion, ok := manifestWork.Annotations["manifestworkreplicaset-generation"]
	if !ok {
		return nil, fmt.Errorf("manifestworkreplicaset generation is required")
	}

	newObj := manifestWork.DeepCopy()
	// generate with UUID v5 based on work name and namespace to make sure uid is not changed across restart
	// TODO: replace uuid.NameSpaceOID with UUID of managed cluster
	uid := uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("%s-%s-%s", newObj.GroupVersionKind().String(), mw.namespace, newObj.Name))).String()
	newObj.UID = types.UID(uid)
	newObj.ResourceVersion = resourceVersion

	source := strings.Replace(mqclient.ManifestsSource, "+", mw.namespace, -1)
	if err := mw.mqClient.Publish(ctx, createRequest, source, newObj); err != nil {
		return nil, err
	}

	klog.Infof("Creating manifest work %v", newObj.ObjectMeta)
	mw.watcher.Receive(watch.Event{
		Type:   watch.Added,
		Object: newObj,
	})

	return newObj, nil
}

func (mw *CloudEventsManifestWorks) Update(ctx context.Context, manifestWork *workv1.ManifestWork, opts metav1.UpdateOptions) (*workv1.ManifestWork, error) {
	updatedObj := manifestWork.DeepCopy()

	// the manifest work is deleting and its finalizers are removed, delete it safely
	if !updatedObj.DeletionTimestamp.IsZero() && len(updatedObj.Finalizers) == 0 {
		// mark the work is deleted
		meta.SetStatusCondition(&updatedObj.Status.Conditions, metav1.Condition{
			Type:    payload.ManifestDeleted,
			Status:  metav1.ConditionTrue,
			Reason:  "ManifestsDeleted",
			Message: fmt.Sprintf("The manifests are deleted from the cluster %s", mw.namespace),
		})

		source := strings.Replace(mqclient.ManifestsStatusSource, "+", mw.namespace, -1)
		if err := mw.mqClient.Publish(ctx, deleteRequest, source, updatedObj); err != nil {
			return nil, err
		}

		klog.Infof("Deleting manifest work, %+v", updatedObj.ObjectMeta)
		mw.watcher.Receive(watch.Event{
			Type:   watch.Deleted,
			Object: updatedObj,
		})

		return updatedObj, nil
	}

	// TODO support updating the manifest spec with update function

	klog.Infof("Updating manifest work, %+v", updatedObj.ObjectMeta)
	mw.watcher.Receive(watch.Event{
		Type:   watch.Modified,
		Object: updatedObj,
	})

	return updatedObj, nil
}

func (mw *CloudEventsManifestWorks) UpdateStatus(ctx context.Context, manifestWork *workv1.ManifestWork, opts metav1.UpdateOptions) (*workv1.ManifestWork, error) {
	oldWork, exists, err := mw.lister.GetByKey(mw.namespace, manifestWork.Name)
	if err != nil {
		return nil, err
	}

	if !exists {
		return nil, errors.NewNotFound(manifestWorkGR, manifestWork.Name)
	}

	newWork := manifestWork.DeepCopy()

	if equality.Semantic.DeepEqual(oldWork.Status, newWork.Status) {
		return manifestWork, nil
	}

	source := strings.Replace(mqclient.ManifestsStatusSource, "+", mw.namespace, -1)
	if err := mw.mqClient.Publish(ctx, statusUpdateRequest, source, newWork); err != nil {
		return nil, err
	}

	klog.Infof("Updating manifest work status, %v", newWork.ObjectMeta)
	mw.watcher.Receive(watch.Event{
		Type:   watch.Modified,
		Object: newWork,
	})

	return newWork, nil
}

func (mw *CloudEventsManifestWorks) Delete(ctx context.Context, name string, opts metav1.DeleteOptions) error {
	// Get the existing manifest work
	manifestWork, err := mw.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}

	// actual deletion should be done after hub receive delete status
	deletedObj := manifestWork.DeepCopy()
	now := metav1.Now()
	deletedObj.DeletionTimestamp = &now

	source := strings.Replace(mqclient.ManifestsSource, "+", mw.namespace, -1)
	if err := mw.mqClient.Publish(ctx, deleteRequest, source, deletedObj); err != nil {
		return err
	}

	return nil
}

func (mw *CloudEventsManifestWorks) DeleteCollection(ctx context.Context, opts metav1.DeleteOptions, listOpts metav1.ListOptions) error {
	klog.Infof("TODO deleting manifest work collection")
	return nil
}

func (mw *CloudEventsManifestWorks) Get(ctx context.Context, name string, opts metav1.GetOptions) (*workv1.ManifestWork, error) {
	klog.Infof("Getting manifest work")
	work, exists, err := mw.lister.GetByKey(mw.namespace, name)
	if err != nil {
		return nil, err
	}

	if !exists {
		return nil, errors.NewNotFound(manifestWorkGR, name)
	}

	return work, nil
}

func (mw *CloudEventsManifestWorks) List(ctx context.Context, opts metav1.ListOptions) (*workv1.ManifestWorkList, error) {
	klog.Infof("Listing manifest work")
	// send resync request here
	if len(mw.namespace) == 0 {
		// hub publishes resync/clusters/manifestsstatus request to get workload status from all clusters
		source := strings.Replace(mqclient.ResyncManifestsStatusSource, "+", "clusters", -1)
		mw.mqClient.Resync(ctx, source)
		return &workv1.ManifestWorkList{}, nil
	}

	// spoke publishes resync/cluster1/manifests request to get workload from a specified cluster
	source := strings.Replace(mqclient.ResyncManifestsSource, "+", mw.namespace, -1)
	mw.mqClient.Resync(ctx, source)
	return &workv1.ManifestWorkList{}, nil
}

func (mw *CloudEventsManifestWorks) Watch(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
	klog.Infof("Watching manifest work")
	return mw.watcher, nil
}

func (mw *CloudEventsManifestWorks) Patch(ctx context.Context, name string, pt types.PatchType, data []byte, opts metav1.PatchOptions, subresources ...string) (result *workv1.ManifestWork, err error) {
	// Get the existing manifest work
	existingManifestWork, err := mw.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}

	// Marshal the existing manifest work to JSON
	existingJSON, err := json.Marshal(existingManifestWork)
	if err != nil {
		return nil, err
	}

	var patchedManifestWorkJSON []byte
	// Apply the patch based on the patch type
	switch pt {
	case types.JSONPatchType:
		patchedData, err := jsonpatch.MergePatch(existingJSON, data)
		if err != nil {
			return nil, err
		}
		patchedManifestWorkJSON, err = strategicpatch.StrategicMergePatch(existingJSON, patchedData, workv1.ManifestWork{})
		if err != nil {
			return nil, err
		}
	case types.MergePatchType:
		patchedManifestWorkJSON, err = strategicpatch.StrategicMergePatch(existingJSON, data, workv1.ManifestWork{})
		if err != nil {
			return nil, err
		}
	case types.StrategicMergePatchType:
		patchedManifestWorkJSON, err = strategicpatch.StrategicMergePatch(existingJSON, data, workv1.ManifestWork{})
		if err != nil {
			return nil, err
		}
	default:
		return nil, fmt.Errorf("unsupported patch type: %s", pt)
	}

	patchedManifestWork := &workv1.ManifestWork{}
	if err := json.Unmarshal(patchedManifestWorkJSON, patchedManifestWork); err != nil {
		return nil, err
	}

	currentResoureVersion, ok := patchedManifestWork.Annotations["manifestworkreplicaset-generation"]
	if !ok {
		return nil, fmt.Errorf("manifestworkreplicaset generation is required")
	}

	patchedManifestWork.ResourceVersion = currentResoureVersion
	source := strings.Replace(mqclient.ManifestsSource, "+", mw.namespace, -1)
	if err := mw.mqClient.Publish(ctx, specUpdateRequest, source, patchedManifestWork); err != nil {
		return nil, err
	}

	klog.Infof("Patching manifest work %v", patchedManifestWork.ObjectMeta)
	mw.watcher.Receive(watch.Event{
		Type:   watch.Modified,
		Object: patchedManifestWork,
	})

	return patchedManifestWork, nil
}

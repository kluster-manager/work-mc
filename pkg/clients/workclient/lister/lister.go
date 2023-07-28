package lister

import (
	"fmt"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclient"
)

// TODO may need a hasSynced method
type ManifestWorkLister struct {
	store cache.Store
}

var _ mqclient.Lister[*workv1.ManifestWork] = &ManifestWorkLister{}

func (l *ManifestWorkLister) List(source, clusterName string) ([]*workv1.ManifestWork, error) {
	objs := l.store.List()
	works := make([]*workv1.ManifestWork, len(objs))
	for i := range objs {
		works[i] = objs[i].(*workv1.ManifestWork)
	}
	return works, nil
}

func (l *ManifestWorkLister) GetByKey(namespace, name string) (*workv1.ManifestWork, bool, error) {
	obj, exists, err := l.store.GetByKey(fmt.Sprintf("%s/%s", namespace, name))
	if err != nil {
		return nil, false, err
	}

	if !exists {
		return nil, false, nil
	}

	work, ok := obj.(*workv1.ManifestWork)
	if !ok {
		return nil, false, fmt.Errorf("failed to convert Object %T to ManifestWork", obj)
	}

	return work, true, nil
}

func (l *ManifestWorkLister) GetWork(id types.UID) *workv1.ManifestWork {
	for _, obj := range l.store.List() {
		work, ok := obj.(*workv1.ManifestWork)
		if !ok {
			return nil
		}

		if work.UID == id {
			return work
		}
	}

	return nil
}

func (l *ManifestWorkLister) SetStore(store cache.Store) {
	l.store = store
}

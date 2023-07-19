package statushash

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"

	workv1 "open-cluster-management.io/api/work/v1"
	"open-cluster-management.io/work/pkg/clients/mqclient"
)

type ManifestWorkStatusHashGetter struct{}

var _ mqclient.StatusHashGetter[*workv1.ManifestWork] = &ManifestWorkStatusHashGetter{}

func NewManifestWorkStatusHashGetter() *ManifestWorkStatusHashGetter {
	return &ManifestWorkStatusHashGetter{}
}

func (h *ManifestWorkStatusHashGetter) Get(work *workv1.ManifestWork) (string, error) {
	statusBytes, err := json.Marshal(work.Status)
	if err != nil {
		return "", fmt.Errorf("failed to marshal work status, %v", err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(statusBytes)), nil
}

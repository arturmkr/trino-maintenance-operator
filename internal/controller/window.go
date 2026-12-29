/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"encoding/json"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/arturmkr/trino-maintenance-operator/internal/maintenance"
)

const windowName = "trino-maintenance-window"

type window struct {
	Namespace            string              `json:"namespace"`
	Name                 string              `json:"name"`
	ClusterName          string              `json:"clusterName"`
	ClusterUID           types.UID           `json:"clusterUID"`
	DrainUID             types.UID           `json:"drainUID"`
	DrainJobUID          types.UID           `json:"drainJobUID,omitempty"`
	PreviousResumeJobUID types.UID           `json:"previousResumeJobUID,omitempty"`
	PreviousResumeUID    types.UID           `json:"previousResumeUID,omitempty"`
	VerifiedOffline      bool                `json:"verifiedOffline,omitempty"`
	Routes               []maintenance.Route `json:"routes"`
}

// The operator creates this object itself (not Helm/Argo). The owner and restore
// receipt change in a single resourceVersion-guarded write, with no expiry.
type windowLock struct {
	cm    corev1.ConfigMap
	owner *window
}

func (r *TrinoMaintenanceReconciler) readWindow(ctx context.Context) (*windowLock, error) {
	key := client.ObjectKey{Namespace: r.LockNamespace, Name: windowName}
	l := &windowLock{}
	err := r.Reader.Get(ctx, key, &l.cm)
	if apierrors.IsNotFound(err) {
		l.cm.ObjectMeta = metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}
		return l, nil
	}
	if err != nil {
		return nil, err
	}
	if !l.cm.DeletionTimestamp.IsZero() {
		return nil, fmt.Errorf("maintenance lock %s is being deleted", key)
	}
	if err := json.Unmarshal([]byte(l.cm.Data["window"]), &l.owner); err != nil {
		return nil, fmt.Errorf("invalid maintenance lock %s: %w", key, err)
	}
	if o := l.owner; o != nil && (o.ClusterUID == "" || o.DrainUID == "" || len(o.Routes) == 0) {
		return nil, fmt.Errorf("incomplete maintenance lock %s", key)
	}
	return l, nil
}

func (r *TrinoMaintenanceReconciler) saveWindow(ctx context.Context, l *windowLock, owner *window) error {
	data, err := json.Marshal(owner)
	if err != nil {
		return err
	}
	l.owner = owner
	l.cm.Data = map[string]string{"window": string(data)}
	if l.cm.ResourceVersion == "" {
		return r.Create(ctx, &l.cm)
	}
	return r.Update(ctx, &l.cm)
}

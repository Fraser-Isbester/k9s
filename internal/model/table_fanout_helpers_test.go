// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"time"

	"github.com/derailed/k9s/internal/fakecluster"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// pod returns a pod the pod renderer can digest.
func pod(name string) *unstructured.Unstructured {
	p := fakecluster.Pod("default", name)
	p.Object["spec"] = map[string]any{"containers": []any{}}
	p.Object["status"] = map[string]any{"phase": "Running"}
	p.SetCreationTimestamp(metav1.NewTime(time.Now().Add(-time.Hour)))

	return p
}

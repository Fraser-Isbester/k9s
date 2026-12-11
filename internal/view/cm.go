// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"github.com/derailed/k9s/internal/client"
)

// ConfigMap represents a configmap viewer.
type ConfigMap struct {
	ResourceViewer
}

// NewConfigMap returns a new viewer.
func NewConfigMap(gvr *client.GVR) ResourceViewer {
	return &ConfigMap{
		ResourceViewer: NewOwnerExtender(
			NewBrowser(gvr),
		),
	}
}

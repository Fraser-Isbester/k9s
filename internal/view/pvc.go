// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"github.com/derailed/k9s/internal/client"
)

// PersistentVolumeClaim represents a PVC custom viewer.
type PersistentVolumeClaim struct {
	ResourceViewer
}

// NewPersistentVolumeClaim returns a new viewer.
func NewPersistentVolumeClaim(gvr *client.GVR) ResourceViewer {
	return &PersistentVolumeClaim{
		ResourceViewer: NewOwnerExtender(NewBrowser(gvr)),
	}
}

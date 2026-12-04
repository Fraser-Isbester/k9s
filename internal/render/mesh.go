// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import (
	"fmt"
	"strings"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tcell/v2"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// MeshEntry is what the mesh view knows of a cluster of the fleet.
type MeshEntry struct {
	// Name identifies the cluster: it is the name of its session.
	Name string
	// Cluster is what to call the cluster.
	Cluster string
	Context string
	Health  string
	MeshID  string
	Network string
	Region  string
	Istio   string
	// Peers is the number of remote clusters the cluster holds a secret for.
	// It is blank if it could not be told.
	Peers string
	// PeersDiffer flags a cluster whose peer count disagrees with the others'.
	PeersDiffer bool
	// EW tells if the cluster has a working east-west gateway: "ok" or "-". It
	// is blank if it could not be told.
	EW string
}

// GetObjectKind returns a schema object.
func (*MeshEntry) GetObjectKind() schema.ObjectKind { return nil }

// DeepCopyObject returns a copy.
func (e *MeshEntry) DeepCopyObject() runtime.Object {
	c := *e

	return &c
}

// Mesh renders the clusters of a mesh.
type Mesh struct {
	Base
}

// ColorerFunc colors a mesh row.
func (Mesh) ColorerFunc() model1.ColorerFunc {
	return func(ns string, h model1.Header, re *model1.RowEvent) tcell.Color {
		if i, ok := h.IndexOf("HEALTH", true); ok && i < len(re.Row.Fields) {
			if strings.TrimSpace(re.Row.Fields[i]) != "ready" {
				return model1.ErrColor
			}
		}
		if i, ok := h.IndexOf("EW", true); ok && i < len(re.Row.Fields) {
			if strings.TrimSpace(re.Row.Fields[i]) == "-" {
				return model1.PendingColor
			}
		}
		if i, ok := h.IndexOf("PEERS", true); ok && i < len(re.Row.Fields) {
			if strings.HasSuffix(strings.TrimSpace(re.Row.Fields[i]), "!") {
				return model1.PendingColor
			}
		}

		return model1.DefaultColorer(ns, h, re)
	}
}

// Header returns a header row.
func (Mesh) Header(string) model1.Header {
	return model1.Header{
		// What tells if the mesh works first: it is the end of the row that a
		// narrow screen cuts.
		model1.HeaderColumn{Name: "CLUSTER"},
		model1.HeaderColumn{Name: "HEALTH"},
		model1.HeaderColumn{Name: "EW"},
		model1.HeaderColumn{Name: "PEERS"},
		model1.HeaderColumn{Name: "NETWORK"},
		model1.HeaderColumn{Name: "ISTIO"},
		model1.HeaderColumn{Name: "REGION"},
		model1.HeaderColumn{Name: "CONTEXT", Attrs: model1.Attrs{Wide: true}},
		model1.HeaderColumn{Name: "MESH-ID", Attrs: model1.Attrs{Wide: true}},
	}
}

// Render renders a cluster of the mesh to screen.
func (Mesh) Render(o any, _ string, r *model1.Row) error {
	e, ok := o.(*MeshEntry)
	if !ok {
		return fmt.Errorf("expected *MeshEntry, but got %T", o)
	}

	peers := e.Peers
	if e.PeersDiffer && peers != "" {
		peers += "!"
	}
	r.ID, r.Cluster = e.Name, e.Name
	r.Fields = model1.Fields{
		e.Cluster,
		e.Health,
		e.EW,
		peers,
		e.Network,
		e.Istio,
		e.Region,
		e.Context,
		e.MeshID,
	}

	return nil
}

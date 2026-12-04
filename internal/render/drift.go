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

// DriftEntry is a workload across the clusters of the fleet.
type DriftEntry struct {
	// GVR is the resource of the workload, such as apps/v1/deployments.
	GVR       string
	Kind      string
	Namespace string
	Name      string
	Clusters  string
	Images    string
	Replicas  string
	Ready     string
	Rev       string
	Drift     string
}

// GetObjectKind returns a schema object.
func (*DriftEntry) GetObjectKind() schema.ObjectKind { return nil }

// DeepCopyObject returns a copy.
func (e *DriftEntry) DeepCopyObject() runtime.Object {
	c := *e

	return &c
}

// Drift renders the workloads of a fleet and where they differ.
type Drift struct {
	Base
}

// ColorerFunc colors a drift row: red where the workload is missing from a
// cluster, yellow where it differs, as usual where it does not.
func (Drift) ColorerFunc() model1.ColorerFunc {
	return func(ns string, h model1.Header, re *model1.RowEvent) tcell.Color {
		if i, ok := h.IndexOf("DRIFT", true); ok && i < len(re.Row.Fields) {
			switch d := strings.TrimSpace(re.Row.Fields[i]); {
			case strings.Contains(d, "missing"):
				return model1.ErrColor
			case d != "":
				return model1.PendingColor
			}
		}

		return model1.DefaultColorer(ns, h, re)
	}
}

// Header returns a header row.
func (Drift) Header(string) model1.Header {
	return model1.Header{
		model1.HeaderColumn{Name: colKind},
		model1.HeaderColumn{Name: colNamespace},
		model1.HeaderColumn{Name: colName},
		model1.HeaderColumn{Name: "CLUSTERS"},
		model1.HeaderColumn{Name: colImages},
		model1.HeaderColumn{Name: "REPLICAS"},
		model1.HeaderColumn{Name: colReady},
		model1.HeaderColumn{Name: "REV"},
		model1.HeaderColumn{Name: "DRIFT"},
	}
}

// Render renders a workload to screen.
func (Drift) Render(o any, _ string, r *model1.Row) error {
	e, ok := o.(*DriftEntry)
	if !ok {
		return fmt.Errorf("expected *DriftEntry, but got %T", o)
	}

	r.ID = fmt.Sprintf("%s|%s|%s", e.GVR, e.Namespace, e.Name)
	r.Fields = model1.Fields{
		e.Kind,
		e.Namespace,
		e.Name,
		e.Clusters,
		e.Images,
		e.Replicas,
		e.Ready,
		e.Rev,
		e.Drift,
	}

	return nil
}

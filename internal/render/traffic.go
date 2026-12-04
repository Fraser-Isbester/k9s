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

const colEndpoints = "ENDPOINTS"

// TrafficEntry is a service across the clusters of the fleet. Its cells tell
// the clusters in fleet order, separated by |.
type TrafficEntry struct {
	Namespace  string
	Name       string
	Clusters   string
	Endpoints  string
	Localities string
	Failover   string
	VS         string
	Flags      string
}

// GetObjectKind returns a schema object.
func (*TrafficEntry) GetObjectKind() schema.ObjectKind { return nil }

// DeepCopyObject returns a copy.
func (e *TrafficEntry) DeepCopyObject() runtime.Object {
	c := *e

	return &c
}

// Traffic renders the services of a fleet and where traffic to them can go.
type Traffic struct {
	Base
}

// ColorerFunc colors a traffic row: red where a cluster holds the service
// with nothing behind it, yellow for the other flags.
func (Traffic) ColorerFunc() model1.ColorerFunc {
	return func(ns string, h model1.Header, re *model1.RowEvent) tcell.Color {
		if i, ok := h.IndexOf("FLAGS", true); ok && i < len(re.Row.Fields) {
			switch f := strings.TrimSpace(re.Row.Fields[i]); {
			case strings.Contains(f, "no-endpoints"), strings.Contains(f, "ew-down"):
				return model1.ErrColor
			case f != "":
				return model1.PendingColor
			}
		}

		return model1.DefaultColorer(ns, h, re)
	}
}

// Header returns a header row.
func (Traffic) Header(string) model1.Header {
	return model1.Header{
		model1.HeaderColumn{Name: colNamespace},
		model1.HeaderColumn{Name: colName},
		// The flags can be long and the end of the row is what a narrow
		// screen cuts: where traffic can go comes before them.
		model1.HeaderColumn{Name: "CLUSTERS", Attrs: model1.Attrs{Clusters: true}},
		model1.HeaderColumn{Name: colEndpoints},
		model1.HeaderColumn{Name: "FAILOVER"},
		model1.HeaderColumn{Name: "FLAGS"},
		model1.HeaderColumn{Name: "VS"},
		model1.HeaderColumn{Name: "LOCALITIES"},
	}
}

// Render renders a service to screen.
func (Traffic) Render(o any, _ string, r *model1.Row) error {
	e, ok := o.(*TrafficEntry)
	if !ok {
		return fmt.Errorf("expected *TrafficEntry, but got %T", o)
	}

	r.ID = e.Namespace + "/" + e.Name
	r.Fields = model1.Fields{
		e.Namespace,
		e.Name,
		e.Clusters,
		e.Endpoints,
		e.Failover,
		e.Flags,
		e.VS,
		e.Localities,
	}

	return nil
}

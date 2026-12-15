// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tcell/v2"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// FleetEntry is a fleet defined in the config, as the fleets view lists it.
type FleetEntry struct {
	Name     string
	Contexts []string
	// Aliases names members for display.
	Aliases map[string]string
	// Missing lists the members that are not contexts of the kubeconfig.
	Missing []string
	// Active tells the fleet is the one the session runs.
	Active bool
}

// FleetCatalog lists the fleets of the config.
type FleetCatalog func() []*FleetEntry

// GetObjectKind returns a schema object.
func (*FleetEntry) GetObjectKind() schema.ObjectKind { return nil }

// DeepCopyObject returns a copy.
func (e *FleetEntry) DeepCopyObject() runtime.Object {
	c := *e

	return &c
}

// Fleet renders the fleets of the config.
type Fleet struct {
	Base
}

// ColorerFunc colors a fleet row: the active one stands out, one that can't be
// used shows as an error.
func (Fleet) ColorerFunc() model1.ColorerFunc {
	return func(ns string, h model1.Header, re *model1.RowEvent) tcell.Color {
		if i, ok := h.IndexOf("MEMBERS", true); ok && i < len(re.Row.Fields) {
			if strings.Contains(re.Row.Fields[i], "(missing)") {
				return model1.ErrColor
			}
		}
		if strings.Contains(strings.TrimSpace(re.Row.Fields[0]), activeMarker) {
			return model1.HighlightColor
		}

		return model1.DefaultColorer(ns, h, re)
	}
}

// Header returns a header row.
func (Fleet) Header(string) model1.Header {
	return model1.Header{
		model1.HeaderColumn{Name: "NAME"},
		model1.HeaderColumn{Name: "CONTEXTS"},
		model1.HeaderColumn{Name: "MEMBERS"},
	}
}

// Render renders a fleet to screen.
func (Fleet) Render(o any, _ string, r *model1.Row) error {
	e, ok := o.(*FleetEntry)
	if !ok {
		return fmt.Errorf("expected *FleetEntry, but got %T", o)
	}

	name := e.Name
	if e.Active {
		name += activeMarker
	}
	members := make([]string, len(e.Contexts))
	for i, c := range e.Contexts {
		members[i] = c
		if al := e.Aliases[c]; al != "" {
			members[i] = al
		}
		for _, m := range e.Missing {
			if m == c {
				members[i] += " (missing)"
			}
		}
	}
	r.ID = e.Name
	r.Fields = model1.Fields{
		name,
		strconv.Itoa(len(e.Contexts)),
		strings.Join(members, ", "),
	}

	return nil
}

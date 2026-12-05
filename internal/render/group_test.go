// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"testing"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
)

func TestGroupSpecs(t *testing.T) {
	uu := map[string]struct {
		r         model1.Renderer
		reduced   []string
		breakdown string
	}{
		"deployment":  {r: &render.Deployment{}, reduced: []string{"READY", "UP-TO-DATE", "AVAILABLE"}, breakdown: "READY"},
		"statefulset": {r: &render.StatefulSet{}, reduced: []string{"READY"}, breakdown: "READY"},
		"daemonset":   {r: &render.DaemonSet{}, reduced: []string{"DESIRED", "CURRENT", "READY", "UP-TO-DATE", "AVAILABLE"}, breakdown: "READY"},
		"service":     {r: &render.Service{}, reduced: []string{"TYPE", "PORTS"}},
	}

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			gs, ok := u.r.(model1.GroupSpecer)
			if !ok {
				t.Fatalf("%T is not a GroupSpecer", u.r)
			}
			spec := gs.GroupSpec(u.r.Header(""))

			assert.Equal(t, u.breakdown, spec.Breakdown)
			assert.ElementsMatch(t, u.reduced, mapKeys(spec.Aggs))
			// What the spec names is what the header has.
			assert.Len(t, spec.Reducers(u.r.Header("")), len(u.reduced))
		})
	}
}

func TestGroupSpecBreakdownNeedsTheColumn(t *testing.T) {
	spec := render.Deployment{}.GroupSpec(model1.Header{{Name: "NAME"}})

	assert.Empty(t, spec.Breakdown)
}

func mapKeys(m map[string]model1.AggFunc) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}

	return out
}

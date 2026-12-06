// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"testing"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	v1 "k8s.io/api/core/v1"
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
			spec := gs.GroupSpec()

			assert.Equal(t, u.breakdown, spec.Breakdown)
			assert.ElementsMatch(t, u.reduced, mapKeys(spec.Aggs))
			// What the spec names is what the header has.
			for _, name := range u.reduced {
				_, ok := u.r.Header("").IndexOf(name, true)
				assert.True(t, ok, name)
			}
			if u.breakdown != "" {
				_, ok := u.r.Header("").IndexOf(u.breakdown, true)
				assert.True(t, ok, u.breakdown)
			}
		})
	}
}

func mapKeys(m map[string]model1.AggFunc) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}

	return out
}

func TestServicePortsUnion(t *testing.T) {
	a := render.ToPorts([]v1.ServicePort{
		{Port: 80, Protocol: "TCP"},
		{Port: 443, Protocol: "TCP"},
	})
	b := render.ToPorts([]v1.ServicePort{
		{Port: 443, Protocol: "TCP"},
		{Name: "dns", Port: 53, Protocol: "UDP"},
	})

	f := render.Service{}.GroupSpec().Aggs["PORTS"]
	assert.Equal(t, "80►0 443►0 dns:53►0╱UDP", f([]string{a, b}, []bool{true, true}))
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package drift_test

import (
	"testing"

	"github.com/derailed/k9s/internal/drift"
	"github.com/stretchr/testify/assert"
)

func TestFacetOf(t *testing.T) {
	o := wl("shop", "web", "img:1", 3, 2)
	f := drift.FacetOf(o, nil, false)
	assert.Equal(t, "3", f.Desired)
	assert.Equal(t, "2", f.Ready)
	assert.Equal(t, "img:1", f.Image)
	assert.Empty(t, f.Rev)
	assert.Equal(t, drift.SpecHash(o), f.Spec)
	assert.False(t, f.HPA)

	f = drift.FacetOf(o, map[string]string{drift.RevisionLabel: "1-20"}, true)
	assert.Equal(t, "1-20", f.Rev)
	assert.True(t, f.HPA)

	f = drift.FacetOf(o, map[string]string{drift.InjectionLabel: "enabled"}, false)
	assert.Equal(t, "default", f.Rev)

	ds := wl("shop", "agent", "img:1", 0, 0)
	ds.SetKind(drift.KindDaemonSet)
	set(t, ds, int64(5), "status", "desiredNumberScheduled")
	set(t, ds, int64(4), "status", "numberReady")
	f = drift.FacetOf(ds, nil, false)
	assert.Equal(t, "5", f.Desired)
	assert.Equal(t, "4", f.Ready)
}

func TestClassify(t *testing.T) {
	base := drift.Facet{Desired: "3", Ready: "3", Image: "img:1", Rev: "a", Spec: "s"}
	with := func(mod func(*drift.Facet)) drift.Facet {
		f := base
		mod(&f)

		return f
	}
	all := []bool{true, true, true}

	uu := map[string]struct {
		kind    string
		present []bool
		ff      []drift.Facet
		e       []string
	}{
		"same": {kind: drift.KindDeployment, present: all, ff: []drift.Facet{base, base, base}},
		"none": {kind: drift.KindDeployment},
		"missing": {
			kind: drift.KindDeployment, present: []bool{true, true, false},
			ff: []drift.Facet{base, base, {Desired: "-", Ready: "-"}}, e: []string{drift.Missing},
		},
		"everything": {
			kind: drift.KindDeployment, present: all,
			ff: []drift.Facet{base, with(func(f *drift.Facet) { f.Image = "img:2" }), with(func(f *drift.Facet) {
				f.Desired, f.Rev, f.Spec = "9", "b", "t"
			})},
			e: []string{drift.Image, drift.Replicas, drift.Rev, drift.Spec},
		},
		"hpa in any cluster hides replicas": {
			kind: drift.KindDeployment, present: all,
			ff: []drift.Facet{base, with(func(f *drift.Facet) { f.HPA = true }), with(func(f *drift.Facet) { f.Desired = "9" })},
		},
		"daemon set has no replicas": {
			kind: drift.KindDaemonSet, present: all,
			ff: []drift.Facet{base, base, with(func(f *drift.Facet) { f.Desired = "9" })},
		},
		"absent facets are ignored": {
			kind: drift.KindDeployment, present: []bool{true, false, true},
			ff: []drift.Facet{base, {Image: "other", Spec: "x", Desired: "-"}, base},
			e:  []string{drift.Missing},
		},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.e, drift.Classify(u.kind, u.present, u.ff))
		})
	}
}

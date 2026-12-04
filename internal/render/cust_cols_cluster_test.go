// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"testing"

	vcfg "github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
)

func TestWithoutClusterCol(t *testing.T) {
	uu := map[string]struct {
		vs   *vcfg.ViewSetting
		cols []string
		pos  int
	}{
		"nil":     {vs: nil, pos: -1},
		"omitted": {vs: &vcfg.ViewSetting{Columns: []string{"NAME", "READY"}}, cols: []string{"NAME", "READY"}, pos: -1},
		"first":   {vs: &vcfg.ViewSetting{Columns: []string{"CLUSTER", "NAME"}}, cols: []string{"NAME"}, pos: 0},
		"middle": {
			vs:   &vcfg.ViewSetting{Columns: []string{"NAME", "CLUSTER|W", "READY:.spec.x"}},
			cols: []string{"NAME", "READY:.spec.x"},
			pos:  1,
		},
		"look-alike": {vs: &vcfg.ViewSetting{Columns: []string{"CLUSTER-REF"}}, cols: []string{"CLUSTER-REF"}, pos: -1},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			orig := u.vs
			var before []string
			if orig != nil {
				before = append(before, orig.Columns...)
			}

			out, pos := render.WithoutClusterCol(u.vs)
			assert.Equal(t, u.pos, pos)
			if u.vs == nil {
				assert.Nil(t, out)
				return
			}
			assert.Equal(t, u.cols, out.Columns)
			assert.Equal(t, before, orig.Columns, "input is left alone")
		})
	}
}

func TestWithoutClusterColKeepsSort(t *testing.T) {
	out, pos := render.WithoutClusterCol(&vcfg.ViewSetting{Columns: []string{"CLUSTER"}, SortColumn: "NAME:asc"})
	assert.Equal(t, 0, pos)
	assert.Equal(t, "NAME:asc", out.SortColumn)
}

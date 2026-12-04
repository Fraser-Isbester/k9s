// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"testing"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// cells returns the fields of the columns of a row.
func cells(t *testing.T, h model1.Header, r *model1.Row, cols ...string) []string {
	t.Helper()

	out := make([]string, 0, len(cols))
	for _, c := range cols {
		i, ok := h.IndexOf(c, true)
		require.True(t, ok, c)
		out = append(out, r.Fields[i])
	}

	return out
}

func TestPodWithoutASampleShowsNA(t *testing.T) {
	po := render.NewPod()
	cols := []string{"CPU", "%CPU/R", "%CPU/L", "MEM", "%MEM/R", "%MEM/L"}

	missing := render.PodWithMetrics{Raw: load(t, "po"), MXMissing: true}
	r := model1.NewRow(14)
	require.NoError(t, po.Render(&missing, "", &r))
	assert.Equal(t, []string{"n/a", "n/a", "n/a", "n/a", "n/a", "n/a"}, cells(t, po.Header(""), &r, cols...))
	assert.Equal(t, "70:170", cells(t, po.Header(""), &r, "MEM/RL")[0], "what is not usage stays")

	// With the default source a pod without metrics is 0, as ever.
	plain := render.PodWithMetrics{Raw: load(t, "po")}
	r = model1.NewRow(14)
	require.NoError(t, po.Render(&plain, "", &r))
	assert.Equal(t, []string{"0", "0", "n/a", "0", "0", "0"}, cells(t, po.Header(""), &r, cols...))
}

func TestNodeWithoutASampleShowsNA(t *testing.T) {
	var no render.Node
	cols := []string{"CPU", "%CPU", "MEM", "%MEM"}

	missing := render.NodeWithMetrics{Raw: load(t, "no"), MXMissing: true}
	r := model1.NewRow(14)
	require.NoError(t, no.Render(&missing, "", &r))
	assert.Equal(t, []string{"n/a", "n/a", "n/a", "n/a"}, cells(t, no.Header(""), &r, cols...))
	assert.Equal(t, "4000", cells(t, no.Header(""), &r, "CPU/A")[0], "the capacity is known")

	plain := render.NodeWithMetrics{Raw: load(t, "no")}
	r = model1.NewRow(14)
	require.NoError(t, no.Render(&plain, "", &r))
	assert.Equal(t, []string{"0", "0", "0", "0"}, cells(t, no.Header(""), &r, cols...))
}

func TestContainerWithoutASampleShowsNA(t *testing.T) {
	var c render.Container
	cols := []string{"CPU", "%CPU/R", "%CPU/L", "MEM", "%MEM/R", "%MEM/L"}

	cres := render.ContainerRes{Container: makeContainer(), Status: makeContainerStatus(), Age: makeAge(), MXMissing: true}
	var r model1.Row
	require.NoError(t, c.Render(cres, "", &r))
	assert.Equal(t, []string{"n/a", "n/a", "n/a", "n/a", "n/a", "n/a"}, cells(t, c.Header(""), &r, cols...))

	cres.MXMissing = false
	require.NoError(t, c.Render(cres, "", &r))
	assert.Equal(t, []string{"0", "0", "0", "0", "0", "0"}, cells(t, c.Header(""), &r, cols...))
}

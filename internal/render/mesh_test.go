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

// A cluster of the mesh view is told apart like a cluster of any merged table,
// by the color its fleet gives it, which is looked up by its context.
func TestMeshRowIsOfItsCluster(t *testing.T) {
	var (
		m render.Mesh
		r model1.Row
	)
	require.NoError(t, m.Render(&render.MeshEntry{Name: "use1", Cluster: "east", Health: "ready"}, "", &r))

	assert.Equal(t, "use1", r.ID)
	assert.Equal(t, "use1", r.Cluster)
	assert.Equal(t, "east", r.Fields[0])
}

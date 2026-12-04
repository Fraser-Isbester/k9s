// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio_test

import (
	"context"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// member describes a fake cluster as the app would.
func member(t *testing.T, c *fakecluster.Cluster, display string, primary, ready bool) istio.Member {
	t.Helper()

	m := istio.Member{
		Name: c.Name(), Context: c.Name(), Display: display, Health: "ready",
		Ready: ready, Primary: primary, Factory: newFactory(t, c),
	}
	if !ready {
		m.Health = "failed"
	}

	return m
}

func entries(t *testing.T, env *istio.Env) []*render.MeshEntry {
	t.Helper()

	var m istio.Mesh
	oo, err := m.List(istio.WithEnv(context.Background(), env), "")
	require.NoError(t, err)
	out := make([]*render.MeshEntry, len(oo))
	for i, o := range oo {
		out[i] = o.(*render.MeshEntry)
	}

	return out
}

func TestMeshList(t *testing.T) {
	use1 := meshCluster(t, "use1")
	addEastWest(use1, "istio-system", true)
	use1.Add(
		remoteSecret("istio-system", "r-euw1", map[string][]byte{"euw1": kubeconfigFor(t, "https://euw1.example.com")}),
		remoteSecret("istio-system", "r-apse2", map[string][]byte{"apse2": kubeconfigFor(t, "https://apse2.example.com")}),
	)
	euw1 := meshCluster(t, "euw1")
	// euw1 forgot apse2: the mesh is half connected.
	euw1.Add(remoteSecret("istio-system", "r-use1", map[string][]byte{"use1": kubeconfigFor(t, "https://use1.example.com")}))
	apse2 := meshCluster(t, "apse2")
	mm := []istio.Member{
		member(t, use1, "us-east", true, true),
		member(t, euw1, "eu-west", false, true),
		member(t, apse2, "ap-south", false, false), // unreachable, as the fleet saw it
	}
	apse2.SetReachable(false)

	var cache istio.Cache
	env := &istio.Env{Members: func() []istio.Member { return mm }, Cache: &cache, Timeout: 3 * time.Second}
	ee := entries(t, env)

	require.Len(t, ee, 3)
	assert.Equal(t, render.MeshEntry{
		Name: "use1", Cluster: "us-east", Context: "use1", Health: "ready",
		MeshID: "use1", Network: "net-use1", Region: "eu-west-1,us-east-1", Istio: "1.22.3,1.23.0 (canary,default)",
		Peers: "2", EW: "ok",
	}, *ee[0])
	assert.Equal(t, "-", ee[1].EW, "euw1 has no east-west gateway")
	assert.Equal(t, "eu-west", ee[1].Cluster)
	assert.Equal(t, "1", ee[1].Peers)
	assert.True(t, ee[1].PeersDiffer, "euw1 disagrees on the number of peers")
	assert.Equal(t, "euw1", ee[1].MeshID)
	assert.False(t, ee[0].PeersDiffer)

	assert.Equal(t, render.MeshEntry{Name: "apse2", Cluster: "ap-south", Context: "apse2", Health: "failed"}, *ee[2],
		"an unreachable cluster shows its health and nothing else")

	t.Run("render", func(t *testing.T) {
		var r render.Mesh
		row := new(model1.Row)
		require.NoError(t, r.Render(ee[1], "", row))
		assert.Equal(t, "euw1", row.ID)
		assert.Equal(t, "1!", row.Fields[7], "the disagreement shows")
		require.NoError(t, r.Render(ee[0], "", row))
		assert.Equal(t, "2", row.Fields[7])
		assert.Equal(t, []string{"CLUSTER", "CONTEXT", "HEALTH", "MESH-ID", "NETWORK", "REGION", "ISTIO", "PEERS", "EW"}, r.Header("").ColumnNames(true))
	})
}

func TestMeshListSlowAndDownClustersDoNotBlock(t *testing.T) {
	fast := meshCluster(t, "fast")
	slow := meshCluster(t, "slow")
	down := meshCluster(t, "down")
	mm := []istio.Member{member(t, fast, "fast", true, true), member(t, slow, "slow", false, true), member(t, down, "down", false, true)}
	slow.SetLatency(time.Second)
	down.SetReachable(false)

	env := &istio.Env{Members: func() []istio.Member { return mm }, Timeout: 300 * time.Millisecond}
	start := time.Now()
	ee := entries(t, env)

	assert.Less(t, time.Since(start), 2*time.Second)
	require.Len(t, ee, 3)
	assert.Equal(t, "fast", ee[0].MeshID)
	assert.Equal(t, "0", ee[0].Peers, "installed, with no remote secret")
	assert.Equal(t, "ready", ee[1].Health, "health is the fleet's: a slow cluster is ready")
	assert.Empty(t, ee[1].MeshID)
	assert.Empty(t, ee[1].Peers)
	assert.Empty(t, ee[2].MeshID)
	assert.False(t, ee[0].PeersDiffer || ee[1].PeersDiffer || ee[2].PeersDiffer, "unknown counts do not count")
}

func TestMeshListSingleCluster(t *testing.T) {
	c := meshCluster(t, "solo")
	env := &istio.Env{Members: func() []istio.Member { return []istio.Member{member(t, c, "solo", true, true)} }}

	ee := entries(t, env)

	require.Len(t, ee, 1)
	assert.Equal(t, "solo", ee[0].MeshID)
	assert.Equal(t, "0", ee[0].Peers)
}

func TestMeshListWithoutEnv(t *testing.T) {
	var m istio.Mesh
	_, err := m.List(context.Background(), "")
	require.Error(t, err)
}

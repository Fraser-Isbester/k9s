// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleetgroup

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRowKeyRoundTrip(t *testing.T) {
	sk := SingleRowKey("east", "default", "web")
	assert.False(t, sk.IsGroup())
	assert.Equal(t, "default/web", sk.FQN())
	assert.Equal(t, Key{NS: "default", Name: "web"}, sk.GroupKey())
	assert.Equal(t, sk, ParseRowKey(sk.String()))

	gk := GroupRowKey("default", "web")
	assert.True(t, gk.IsGroup())
	assert.Equal(t, "default/web", gk.FQN())
	assert.Equal(t, Key{NS: "default", Name: "web"}, gk.GroupKey())
	assert.Equal(t, gk, ParseRowKey(gk.String()))

	plain := ParseRowKey("kube-system/coredns")
	assert.False(t, plain.IsGroup())
	assert.Empty(t, plain.Cluster)
	assert.Equal(t, "kube-system", plain.NS)
	assert.Equal(t, "coredns", plain.Name)
}

func TestSingleRowDeltaAndStateFlip(t *testing.T) {
	g := New(testSpec, []string{"east", "west"})
	parts := []Part{
		part("east", 1,
			row("d", "only-east-1", "1/1", "ClusterIP", 1),
			row("d", "only-east-2", "1/1", "ClusterIP", 1),
			row("d", "shared", "1/1", "ClusterIP", 1),
		),
		part("west", 1,
			row("d", "shared", "1/1", "ClusterIP", 1),
		),
	}
	g.Update(parts)
	g.stats = stats{}

	// O(C) single-row upsert on west.
	upd := row("d", "shared", "2/2", "ClusterIP", 1)
	out := g.ApplyRowDelta("west", &upd)
	assert.False(t, out.Reset)
	require.Len(t, out.Upserts, 1)
	assert.Equal(t, 1, g.stats.aggregated, "only the 1 touched group should be aggregated")

	// West turning stale puts every group in doubt, those it has no row of
	// too: that it does not hold them is no longer certain.
	g.stats = stats{}
	out = g.SetClusterState("west", PartStale)
	assert.False(t, out.Reset)
	require.Len(t, out.Upserts, 3)
	for _, r := range out.Upserts {
		if r.ID != GroupID(Key{NS: "d", Name: "shared"}) {
			assert.Equal(t, "1?", r.Fields[0], "west may have it too")
		}
	}

	// Back to listed, only the groups that were in doubt are aggregated again.
	g.stats = stats{}
	out = g.SetClusterState("west", PartListed)
	assert.False(t, out.Reset)
	assert.Equal(t, 3, g.stats.aggregated)
	for _, r := range out.Upserts {
		if r.ID != GroupID(Key{NS: "d", Name: "shared"}) {
			assert.Equal(t, "1", r.Fields[0])
		}
	}

	// O(C) single-row delete on west.
	g.stats = stats{}
	out = g.DeleteRowDelta("west", "d/shared")
	assert.False(t, out.Reset)
	require.Len(t, out.Upserts, 1)
	assert.Equal(t, 1, g.stats.aggregated)
}

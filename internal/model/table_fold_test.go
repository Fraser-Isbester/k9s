// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"math"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleetgroup"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// What a table is folded by is told by the resource, by column name: it does
// not depend on the header of the cluster that happens to be listed first.
func TestFoldSpecComesFromTheResource(t *testing.T) {
	ta := NewTable(client.DpGVR)

	spec := ta.foldSpec(&fleetgroup.Spec{}, -1)
	assert.Contains(t, spec.Aggs, "READY")
	assert.Contains(t, spec.Aggs, "UP-TO-DATE")
	assert.Contains(t, spec.Aggs, "AVAILABLE")
	assert.Equal(t, "READY", spec.Breakdown)
	assert.Equal(t, math.MaxInt32, spec.ClusterPos, "the clusters go before the age, unless the view says")

	assert.Equal(t, 0, ta.foldSpec(&fleetgroup.Spec{}, 0).ClusterPos, "a view may start with the clusters")

	spec = ta.foldSpec(&fleetgroup.Spec{Aliases: map[string]string{"a": "A"}}, 3)
	assert.Equal(t, 3, spec.ClusterPos)
	assert.Equal(t, map[string]string{"a": "A"}, spec.Aliases)

	// What the view asked for is not overridden.
	own := fleetgroup.Spec{}
	own.Breakdown = "STATUS"
	assert.Equal(t, "STATUS", ta.foldSpec(&own, -1).Breakdown)
}

// A feed that is started again for a session lists from the start. Its versions
// are not those of the feed it replaces, or what was cached of the old one would
// be taken for what the new one lists.
func TestFeedVersionsAreUniqueAcrossFeeds(t *testing.T) {
	ta := NewTable(client.PodGVR)
	hdr := model1.Header{{Name: "NAME"}}
	rows := func(names ...string) model1.Rows {
		var rr model1.Rows
		for _, n := range names {
			rr = append(rr, model1.Row{ID: "default/" + n, Fields: model1.Fields{n}})
		}

		return rr
	}

	seen := map[uint64]string{}
	for i, n := range []string{"first", "second"} {
		f := &clusterFeed{t: ta, name: "east"}
		require.True(t, f.commit(1, &fetched{header: hdr, rows: rows("a")}, "e", time.Minute, time.Now()), n)
		first := f.part.Load()
		f.commit(2, &fetched{header: hdr, rows: rows("a", "b")}, "e", time.Minute, time.Now())
		second := f.part.Load()

		for _, v := range []uint64{first.ver, second.ver} {
			other, dup := seen[v]
			assert.False(t, dup, "feed %d has version %d of feed %q", i, v, other)
			seen[v] = n
		}
		assert.NotEqual(t, first.ver, second.ver)
		assert.NotZero(t, first.hver)
	}
}

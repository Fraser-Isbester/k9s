// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleetgroup

import (
	"fmt"
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tview"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testHeader = model1.Header{
	{Name: "NAMESPACE"},
	{Name: "NAME"},
	{Name: "READY"},
	{Name: "TYPE"},
	{Name: "AGE", Attrs: model1.Attrs{Time: true}},
}

var testSpec = Spec{GroupSpec: model1.GroupSpec{
	Aggs:      map[string]AggFunc{"READY": model1.AggSumRatio, "TYPE": model1.AggSame},
	Breakdown: "READY",
}}

var epoch = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)

func row(ns, name, ready, typ string, ageDays int) model1.Row {
	age := epoch.Add(-time.Duration(ageDays) * 24 * time.Hour)

	return model1.Row{
		ID:     client.FQN(ns, name),
		Fields: model1.Fields{ns, name, ready, typ, strconv.Itoa(ageDays) + "d"},
		Age:    age,
	}
}

func part(cluster string, ver uint64, rows ...model1.Row) Part {
	return Part{Cluster: cluster, State: PartListed, Header: testHeader, Rows: rows, Ver: ver, HVer: 1}
}

func byID(rr model1.Rows) map[string]model1.Row {
	m := make(map[string]model1.Row, len(rr))
	for _, r := range rr {
		m[r.ID] = r
	}

	return m
}

func TestGroupsOneRowPerObject(t *testing.T) {
	g := New(testSpec, []string{"east", "west", "north"})
	out := g.Update([]Part{
		part("east", 1, row("default", "web", "3/3", "ClusterIP", 10), row("default", "db", "1/1", "ClusterIP", 3)),
		part("west", 1, row("default", "web", "2/3", "ClusterIP", 20)),
		{Cluster: "north", State: PartUnknown},
	})

	require.True(t, out.Reset)
	assert.Empty(t, out.Deleted)
	assert.Equal(t, 2, g.Len())

	names := make([]string, len(out.Header))
	for i, c := range out.Header {
		names[i] = c.Name
	}
	assert.Equal(t, []string{"CLUSTERS", "CLUSTER-NAMES", "BY-CLUSTER", "NAMESPACE", "NAME", "READY", "TYPE", "AGE"}, names)
	assert.False(t, out.Header[0].Wide, "the count is shown")
	assert.Equal(t, tview.AlignRight, out.Header[0].Align)
	for _, c := range out.Header[1:3] {
		assert.True(t, c.Clusters)
		assert.True(t, c.Wide, "the names are for wide tables")
	}

	rows := byID(out.Upserts)
	web := rows[GroupID(Key{NS: "default", Name: "web"})]
	assert.Equal(t, model1.Fields{"2?", "east|west|north?", "east(3/3)|west(2/3)|north(?)", "default", "web", "5/6?", "ClusterIP", "20d"}, web.Fields)
	assert.Equal(t, epoch.Add(-20*24*time.Hour), web.Age, "oldest")
	assert.Empty(t, web.Cluster)

	db := rows[GroupID(Key{NS: "default", Name: "db"})]
	assert.Equal(t, model1.Fields{"1?", "east|north?", "east(1/1)|north(?)", "default", "db", "1/1?", "ClusterIP", "3d"}, db.Fields)
}

func TestMembers(t *testing.T) {
	g := New(testSpec, []string{"east", "west", "north", "south"})
	g.Update([]Part{
		part("east", 1, row("default", "web", "3/3", "ClusterIP", 10)),
		part("west", 1, row("default", "other", "1/1", "ClusterIP", 10)),
		{Cluster: "north", State: PartUnknown},
		{Cluster: "south", State: PartStale, Header: testHeader, Ver: 1, HVer: 1, Rows: model1.Rows{row("default", "web", "1/1", "ClusterIP", 1)}},
	})

	mm, ok := g.Members(GroupID(Key{NS: "default", Name: "web"}))
	require.True(t, ok)
	require.Len(t, mm, 4)
	assert.Equal(t, []string{"east", "west", "north", "south"}, []string{mm[0].Cluster, mm[1].Cluster, mm[2].Cluster, mm[3].Cluster})
	assert.Equal(t, []MemberState{Present, Absent, Unknown, Stale}, []MemberState{mm[0].State, mm[1].State, mm[2].State, mm[3].State})
	assert.Equal(t, client.ClusterFQN("east", "default/web"), mm[0].ID)
	assert.Equal(t, client.ClusterFQN("west", "default/web"), mm[1].ID)
	assert.Equal(t, "3/3", mm[0].Row.Fields[2])

	_, ok = g.Members(GroupID(Key{NS: "default", Name: "nope"}))
	assert.False(t, ok)
}

func TestDefaultNeverSums(t *testing.T) {
	h := model1.Header{{Name: "NAMESPACE"}, {Name: "NAME"}, {Name: "RESTARTS"}}
	mk := func(c, v string) Part {
		return Part{Cluster: c, State: PartListed, Header: h, Ver: 1, HVer: 1, Rows: model1.Rows{
			{ID: "d/x", Fields: model1.Fields{"d", "x", v}},
		}}
	}
	g := New(Spec{}, []string{"a", "b", "c"})
	out := g.Update([]Part{mk("a", "1"), mk("b", "2"), mk("c", "2")})

	require.Len(t, out.Upserts, 1)
	assert.Equal(t, model1.Fields{"3", "a|b|c", "d", "x", "1|2|2"}, out.Upserts[0].Fields)
}

func TestUnchangedPartsCostNothing(t *testing.T) {
	g := New(testSpec, []string{"east", "west"})
	parts := []Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 1), row("d", "b", "1/1", "ClusterIP", 1)),
		part("west", 1, row("d", "a", "1/1", "ClusterIP", 1)),
	}
	g.Update(parts)
	g.stats = stats{}

	out := g.Update(parts)

	assert.False(t, out.Reset)
	assert.Empty(t, out.Upserts)
	assert.Empty(t, out.Deleted)
	assert.Equal(t, stats{skipped: 2}, g.stats)
}

func TestDeltaTouchesOnlyItsRows(t *testing.T) {
	const n = 500
	var rows []model1.Row
	for i := range n {
		rows = append(rows, row("d", fmt.Sprintf("w%03d", i), "1/1", "ClusterIP", 1))
	}
	g := New(testSpec, []string{"east", "west"})
	g.Update([]Part{part("east", 1, rows...), part("west", 1, rows[:10]...)})
	g.stats = stats{}

	next := slices.Clone(rows)
	next[7] = row("d", "w007", "0/1", "ClusterIP", 1)
	p := part("east", 2, next...)
	p.Delta = &Delta{From: 1, Changed: model1.Rows{next[7]}}
	out := g.Update([]Part{p, part("west", 1, rows[:10]...)})

	require.Len(t, out.Upserts, 1)
	assert.Equal(t, GroupID(Key{NS: "d", Name: "w007"}), out.Upserts[0].ID)
	assert.Equal(t, "east(0/1)|west(1/1)", out.Upserts[0].Fields[2])
	assert.Empty(t, out.Deleted)
	assert.Equal(t, 1, g.stats.deltas)
	assert.Equal(t, 0, g.stats.diffs)
	assert.Equal(t, 1, g.stats.compared, "one row looked at")
	assert.Equal(t, 1, g.stats.aggregated, "one group reduced")
	assert.Equal(t, 1, g.stats.skipped)

	// A delta to another version is not trusted: the part is compared.
	g.stats = stats{}
	q := part("east", 3, slices.Delete(slices.Clone(next), 0, 1)...)
	q.Delta = &Delta{From: 99, Changed: model1.Rows{next[1]}}
	out = g.Update([]Part{q, part("west", 1, rows[:10]...)})

	assert.Equal(t, 1, g.stats.diffs)
	assert.Equal(t, 0, g.stats.deltas)
	assert.Equal(t, n-1, g.stats.compared)
	assert.Empty(t, out.Deleted, "w000 is still on west")
	assert.Equal(t, 1, g.stats.aggregated)
	require.Len(t, out.Upserts, 1)
	assert.Equal(t, "west", out.Upserts[0].Fields[1])
}

func TestDeltaOfTheLastRowScansNothing(t *testing.T) {
	const n = 500
	var rows []model1.Row
	for i := range n {
		rows = append(rows, row("d", fmt.Sprintf("w%03d", i), "1/1", "ClusterIP", 1))
	}
	g := New(testSpec, []string{"east"})
	g.Update([]Part{part("east", 1, rows...)})
	g.stats = stats{}

	next := slices.Clone(rows)
	next[n-1] = row("d", "w499", "0/1", "ClusterIP", 1)
	p := part("east", 2, next...)
	p.Delta = &Delta{From: 1, Changed: model1.Rows{next[n-1]}}
	// What the delta holds is all it takes: the rows of the part are not looked at.
	p.Rows = nil
	out := g.Update([]Part{p})

	require.Len(t, out.Upserts, 1)
	assert.Equal(t, GroupID(Key{NS: "d", Name: "w499"}), out.Upserts[0].ID)
	assert.Equal(t, "east(0/1)", out.Upserts[0].Fields[2])
	assert.Equal(t, 1, g.stats.compared)
}

func TestGroupGoesWhenItsLastMemberDoes(t *testing.T) {
	g := New(testSpec, []string{"east", "west"})
	g.Update([]Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 1), row("d", "b", "1/1", "ClusterIP", 1)),
		part("west", 1, row("d", "a", "1/1", "ClusterIP", 1)),
	})
	p := part("east", 2, row("d", "a", "1/1", "ClusterIP", 1))
	p.Delta = &Delta{From: 1, Deleted: []string{"d/b"}}
	out := g.Update([]Part{p, part("west", 1, row("d", "a", "1/1", "ClusterIP", 1))})

	assert.Equal(t, []string{GroupID(Key{NS: "d", Name: "b"})}, out.Deleted)
	assert.Empty(t, out.Upserts)
	assert.Equal(t, 1, g.Len())
}

func TestClusterStateChangeMarksItsRows(t *testing.T) {
	g := New(testSpec, []string{"east", "west"})
	parts := []Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 1)),
		part("west", 1, row("d", "a", "1/1", "ClusterIP", 1)),
	}
	g.Update(parts)
	g.stats = stats{}

	// West could not be listed: it keeps the rows it had.
	parts[1].State = PartStale
	out := g.Update(parts)

	assert.False(t, out.Reset)
	assert.Empty(t, out.Deleted)
	require.Len(t, out.Upserts, 1, "the row says west is stale")
	assert.Equal(t, "east|west~", out.Upserts[0].Fields[1])
	assert.Equal(t, "east(1/1)|west(1/1~)", out.Upserts[0].Fields[2])
	mm, _ := g.Members(GroupID(Key{NS: "d", Name: "a"}))
	assert.Equal(t, Stale, mm[1].State)
	assert.Equal(t, Present, mm[0].State)

	// And not so when it is listed again.
	parts[1].State = PartListed
	out = g.Update(parts)
	require.Len(t, out.Upserts, 1)
	assert.Equal(t, "east|west", out.Upserts[0].Fields[1])
}

// A cluster that has no rows to show is not one that lacks the object.
func TestUnknownIsNotAbsent(t *testing.T) {
	g := New(testSpec, []string{"east", "west", "north"})
	id := GroupID(Key{NS: "d", Name: "a"})
	parts := []Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 1)),
		part("west", 1, row("d", "b", "1/1", "NodePort", 1)),
		{Cluster: "north", State: PartUnknown},
	}
	out := g.Update(parts)
	a := byID(out.Upserts)[id]

	// west is listed and lacks a: it is not named. north is not known: it is.
	assert.Equal(t, "east|north?", a.Fields[1])
	assert.Equal(t, "east(1/1)|north(?)", a.Fields[2])
	assert.Equal(t, "1/1?", a.Fields[5], "the total is of the clusters known, and says so")
	assert.Equal(t, "ClusterIP", a.Fields[6], "values that agree stay as they are")

	// Where values differ, a cluster that is absent is a dash and one unknown a mark.
	parts[1] = part("west", 2, row("d", "a", "0/1", "NodePort", 1))
	out = g.Update(parts)
	a = byID(out.Upserts)[id]
	assert.Equal(t, "east|west|north?", a.Fields[1])
	assert.Equal(t, "ClusterIP|NodePort", a.Fields[6])

	// north is listed, and has nothing of it.
	parts[2] = part("north", 1)
	out = g.Update(parts)
	a = byID(out.Upserts)[id]
	assert.Equal(t, "east|west", a.Fields[1])
	assert.Equal(t, "1/2", a.Fields[5])
}

func TestClusterThatLeavesTakesItsRowsAndKeepsTheTable(t *testing.T) {
	g := New(testSpec, []string{"east", "west"})
	g.Update([]Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 1)),
		part("west", 1, row("d", "a", "1/1", "ClusterIP", 1), row("d", "w", "1/1", "ClusterIP", 1)),
	})

	out := g.Update([]Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 1)),
		{Cluster: "west", State: PartUnknown},
	})

	assert.False(t, out.Reset, "same columns: the table is not replaced")
	assert.Equal(t, []string{GroupID(Key{NS: "d", Name: "w"})}, out.Deleted)
	require.Len(t, out.Upserts, 1)
	assert.Equal(t, "east|west?", out.Upserts[0].Fields[1], "west is not known to lack it")
}

func TestHeaderChangeStartsOver(t *testing.T) {
	g := New(testSpec, []string{"east"})
	g.Update([]Part{part("east", 1, row("d", "a", "1/1", "ClusterIP", 1))})

	p := part("east", 2, row("d", "a", "1/1", "ClusterIP", 1))
	p.HVer = 2
	p.Header = slices.Clone(testHeader[:4])
	p.Rows = model1.Rows{{ID: "d/a", Fields: model1.Fields{"d", "a", "1/1", "ClusterIP"}}}
	out := g.Update([]Part{p})

	assert.True(t, out.Reset)
	assert.Len(t, out.Upserts, 1)
	assert.Equal(t, 2, g.stats.rebuilds)
}

func TestClusterSetChangeStartsOver(t *testing.T) {
	g := New(testSpec, []string{"east"})
	g.Update([]Part{part("east", 1, row("d", "a", "1/1", "ClusterIP", 1))})

	out := g.Update([]Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 1)),
		part("west", 1, row("d", "a", "1/1", "ClusterIP", 1)),
	})

	assert.True(t, out.Reset)
	require.Len(t, out.Upserts, 1)
	assert.Equal(t, "east|west", out.Upserts[0].Fields[1])
}

func TestAliasesNameClusters(t *testing.T) {
	spec := testSpec
	spec.Aliases = map[string]string{"east": "E"}
	g := New(spec, []string{"east", "west"})
	out := g.Update([]Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 1)),
		part("west", 1, row("d", "a", "2/2", "ClusterIP", 1)),
	})

	assert.Equal(t, "E|west", out.Upserts[0].Fields[1])
	assert.Equal(t, "E(1/1)|west(2/2)", out.Upserts[0].Fields[2])
	assert.False(t, spec.Same(testSpec))
	assert.True(t, testSpec.Same(testSpec))
}

func TestMissingColumnOfACluster(t *testing.T) {
	short := testHeader[:4]
	g := New(Spec{}, []string{"a", "b"})
	out := g.Update([]Part{
		{Cluster: "a", State: PartListed, Header: testHeader, Ver: 1, HVer: 1, Rows: model1.Rows{row("d", "x", "1/1", "ClusterIP", 4)}},
		{Cluster: "b", State: PartListed, Header: short, Ver: 1, HVer: 1, Rows: model1.Rows{{ID: "d/x", Fields: model1.Fields{"d", "x", "1/1", "ClusterIP"}}}},
	})

	require.Len(t, out.Upserts, 1)
	// The cluster that has no AGE does not make the others differ.
	assert.Equal(t, model1.Fields{"2", "a|b", "d", "x", "1/1", "ClusterIP", "4d"}, out.Upserts[0].Fields)
}

// A cluster that has the object but whose view leaves out a column that is
// added up says so in the total: it is not a cluster that counts for nothing.
func TestTotalSaysWhatALackingClusterLeavesOut(t *testing.T) {
	g := New(testSpec, []string{"a", "b"})
	short := model1.Header{{Name: "NAMESPACE"}, {Name: "NAME"}, {Name: "TYPE"}}
	out := g.Update([]Part{
		part("a", 1, row("d", "x", "2/3", "ClusterIP", 4)),
		{Cluster: "b", State: PartListed, Header: short, Ver: 1, HVer: 1, Rows: model1.Rows{{ID: "d/x", Fields: model1.Fields{"d", "x", "ClusterIP"}}}},
	})

	require.Len(t, out.Upserts, 1)
	assert.Equal(t, "2/3?", out.Upserts[0].Fields[5])
}

// What a cluster that could not be listed is cached to lack is not known to be
// lacking: it may have the object by now.
func TestStaleClusterWithoutTheObjectIsUncertain(t *testing.T) {
	g := New(testSpec, []string{"east", "west"})
	id := GroupID(Key{NS: "d", Name: "api"})
	parts := []Part{
		part("east", 1, row("d", "other", "1/1", "ClusterIP", 1)),
		{Cluster: "west", State: PartStale, Header: testHeader, Ver: 1, HVer: 1},
	}
	g.Update(parts)

	// East then creates api, and west is still not listed.
	parts[0] = part("east", 2, row("d", "other", "1/1", "ClusterIP", 1), row("d", "api", "1/1", "ClusterIP", 1))
	parts[0].Delta = &Delta{From: 1, Changed: model1.Rows{parts[0].Rows[1]}}
	out := g.Update(parts)

	api := byID(out.Upserts)[id]
	assert.Equal(t, "east|west?", api.Fields[1])
	assert.Equal(t, "east(1/1)|west(?)", api.Fields[2])
	assert.Equal(t, "1/1?", api.Fields[5], "the total is of east alone")
	mm, ok := g.Members(id)
	require.True(t, ok)
	assert.Equal(t, Unknown, mm[1].State)

	// Listed again, west tells.
	parts[1] = part("west", 2)
	out = g.Update(parts)
	assert.Equal(t, "east", byID(out.Upserts)[id].Fields[1])
	mm, _ = g.Members(id)
	assert.Equal(t, Absent, mm[1].State)
}

func TestGroupable(t *testing.T) {
	uu := map[string]struct {
		gvr   *client.GVR
		extra []string
		e     bool
	}{
		"deployments": {gvr: client.DpGVR, e: true},
		"services":    {gvr: client.SvcGVR, e: true},
		"pods":        {gvr: client.PodGVR},
		"nodes":       {gvr: client.NodeGVR},
		"metrics":     {gvr: client.PmxGVR},
		"events":      {gvr: client.EvGVR},
		"namespaces":  {gvr: client.NsGVR, e: true},
		"crds":        {gvr: client.CrdGVR},
		"extra":       {gvr: client.DpGVR, extra: []string{"Deployments"}},
		"extra-group": {gvr: client.DpGVR, extra: []string{"apps/deployments"}},
		"extra-full":  {gvr: client.DpGVR, extra: []string{"apps/v1/deployments"}},
		"extra-other": {gvr: client.DpGVR, extra: []string{"statefulsets"}, e: true},
		"nil":         {},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.e, Groupable(u.gvr, u.extra))
		})
	}
}

// TestIncrementalIsRebuild feeds random events and checks that what the
// incremental updates give out is what a grouper that starts from scratch gives
// for the same parts.
func TestIncrementalIsRebuild(t *testing.T) {
	for seed := range uint64(40) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) { runProperty(t, seed) })
	}
}

func runProperty(t *testing.T, seed uint64) {
	t.Helper()

	rnd := rand.New(rand.NewPCG(seed, seed*7919+1)) //nolint:gosec // reproducible test data.
	clusters := []string{"c0", "c1", "c2", "c3"}
	sim := make([]*simPart, len(clusters))
	for i, c := range clusters {
		sim[i] = &simPart{name: c, rows: map[string]model1.Row{}, state: PartListed, ver: 1, hver: 1}
	}
	g := New(testSpec, clusters)
	table := map[string]model1.Row{}
	var hdr model1.Header

	for step := range 300 {
		sp := sim[rnd.IntN(len(sim))]
		switch r := rnd.IntN(20); {
		case r < 11:
			sp.upsert(rnd)
		case r < 15:
			sp.remove(rnd)
		case r == 15:
			sp.flip(rnd)
		case r == 16:
			sp.churn(rnd, 25)
		case r == 17:
			sp.dropDelta = !sp.dropDelta
		case r == 18 && rnd.IntN(4) == 0:
			sp.narrow = !sp.narrow
			sp.hver++
			sp.ver++
			sp.delta = nil
			sp.relayout()
		}

		parts := make([]Part, len(sim))
		for i, s := range sim {
			parts[i] = s.part()
		}
		out := g.Update(parts)
		for _, s := range sim {
			s.commit()
		}

		if out.Reset {
			table = map[string]model1.Row{}
		}
		for _, id := range out.Deleted {
			delete(table, id)
		}
		for _, r := range out.Upserts {
			table[r.ID] = r
		}
		hdr = out.Header

		want := New(testSpec, clusters)
		full := want.Update(parts)
		wantTable := byID(full.Upserts)
		require.Equal(t, full.Header, hdr, "step %d header", step)
		require.Len(t, table, len(wantTable), "step %d row count", step)
		for id, w := range wantTable {
			got, ok := table[id]
			require.True(t, ok, "step %d: %q missing", step, id)
			require.Equal(t, w.Fields, got.Fields, "step %d: %q", step, id)
			require.True(t, w.Age.Equal(got.Age), "step %d: %q age", step, id)
		}
		require.Equal(t, want.Len(), g.Len(), "step %d", step)
		for id := range wantTable {
			a, _ := g.Members(id)
			b, _ := want.Members(id)
			require.Equal(t, b, a, "step %d members of %q", step, id)
		}
	}
}

// simPart plays a cluster feed: it changes its rows, and tells how.
type simPart struct {
	name      string
	rows      map[string]model1.Row
	state     PartState
	ver, hver uint64
	narrow    bool
	dropDelta bool
	// delta is what changed since the last commit.
	delta *Delta
	last  uint64
}

func (s *simPart) touch(id string, deleted bool) {
	if s.delta == nil {
		s.delta = &Delta{From: s.ver}
		s.ver++
	}
	if deleted {
		s.delta.Deleted = append(s.delta.Deleted, id)
		return
	}
	s.delta.Changed = append(s.delta.Changed, model1.Row{ID: id})
}

func (s *simPart) upsert(rnd *rand.Rand) {
	if s.state == PartUnknown {
		return
	}
	name := fmt.Sprintf("w%d", rnd.IntN(12))
	ns := []string{"a", "b"}[rnd.IntN(2)]
	r := row(ns, name, fmt.Sprintf("%d/%d", rnd.IntN(4), rnd.IntN(4)), []string{"ClusterIP", "NodePort"}[rnd.IntN(2)], rnd.IntN(50))
	if s.narrow {
		r.Fields = r.Fields[:4]
	}
	if old, ok := s.rows[r.ID]; ok && old.Fields.Equal(r.Fields) && old.Age.Equal(r.Age) {
		return
	}
	s.rows[r.ID] = r
	s.touch(r.ID, false)
}

func (s *simPart) remove(rnd *rand.Rand) {
	for id := range s.rows {
		if rnd.IntN(3) == 0 {
			delete(s.rows, id)
			s.touch(id, true)
			return
		}
	}
}

// flip changes how the cluster stands: listed, stale, or out.
func (s *simPart) flip(rnd *rand.Rand) {
	was := s.state
	s.state = []PartState{PartListed, PartStale, PartUnknown}[rnd.IntN(3)]
	switch {
	case was == PartUnknown && s.state != PartUnknown:
		s.rows = map[string]model1.Row{}
		s.ver++
		s.hver++
		s.delta = nil
	case was != PartUnknown && s.state == PartUnknown:
		s.rows = map[string]model1.Row{}
		s.ver++
		s.hver++
		s.delta = nil
	}
}

// churn replaces many rows at once, without a delta to tell of it.
func (s *simPart) churn(rnd *rand.Rand, n int) {
	if s.state == PartUnknown {
		return
	}
	for range n {
		s.upsert(rnd)
		if rnd.IntN(3) == 0 {
			s.remove(rnd)
		}
	}
	s.delta = nil
}

func (s *simPart) relayout() {
	for id, r := range s.rows {
		if s.narrow && len(r.Fields) > 4 {
			r.Fields = r.Fields[:4]
		} else if !s.narrow && len(r.Fields) == 4 {
			r.Fields = append(slices.Clone(r.Fields), "0d")
		}
		s.rows[id] = r
	}
}

func (s *simPart) part() Part {
	p := Part{Cluster: s.name, State: s.state, Ver: s.ver, HVer: s.hver}
	if s.state == PartUnknown {
		return p
	}
	p.Header = testHeader
	if s.narrow {
		p.Header = testHeader[:4]
	}
	ids := make([]string, 0, len(s.rows))
	for id := range s.rows {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		p.Rows = append(p.Rows, s.rows[id])
	}
	if s.delta != nil && !s.dropDelta {
		p.Delta = &Delta{From: s.delta.From, Deleted: slices.Clone(s.delta.Deleted)}
		// A row that was changed and removed since is among the deleted.
		seen := map[string]bool{}
		for _, c := range s.delta.Changed {
			if r, ok := s.rows[c.ID]; ok && !seen[c.ID] {
				seen[c.ID] = true
				p.Delta.Changed = append(p.Delta.Changed, r)
			}
		}
	}

	return p
}

func (s *simPart) commit() {
	s.delta = nil
	s.last = s.ver
}

// The rows of a part are the part's: the grouper holds copies, and not pointers
// into the slice, which would keep every version of it alive.
func TestGrouperHoldsNoPointerIntoTheRowsOfAPart(t *testing.T) {
	g := New(testSpec, []string{"east", "west"})
	parts := []Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 5)),
		part("west", 1, row("d", "a", "1/1", "ClusterIP", 7)),
	}
	g.Update(parts)
	want := parts[0].Rows[0].Age

	parts[0].Rows[0].Age = time.Time{}
	parts[0].Rows[0].ID = "elsewhere"

	mm, ok := g.Members(GroupID(Key{NS: "d", Name: "a"}))
	require.True(t, ok)
	assert.Equal(t, want, mm[0].Row.Age)
	assert.Equal(t, client.FQN("d", "a"), mm[0].Row.ID)
}

// By default the count of clusters goes before the age, and what lists the
// clusters follows it: a table starts with what names its objects.
func TestClusterCountGoesBeforeTheAge(t *testing.T) {
	spec := testSpec
	spec.ClusterPos = -1
	g := New(spec, []string{"east", "west"})
	out := g.Update([]Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 1)),
		part("west", 1, row("d", "a", "1/1", "ClusterIP", 1)),
	})

	names := make([]string, len(out.Header))
	for i, c := range out.Header {
		names[i] = c.Name
	}
	assert.Equal(t, []string{"NAMESPACE", "NAME", "READY", "TYPE", "CLUSTERS", "CLUSTER-NAMES", "BY-CLUSTER", "AGE"}, names)
	assert.Equal(t, model1.Fields{"d", "a", "2/2", "ClusterIP", "2", "east|west", "east(1/1)|west(1/1)", "1d"}, out.Upserts[0].Fields)
}

// A fleet of a hundred clusters does not make a hundred names.
func TestClusterNamesAreCapped(t *testing.T) {
	var (
		names []string
		parts []Part
	)
	for i := range 100 {
		c := fmt.Sprintf("c%03d", i)
		names = append(names, c)
		parts = append(parts, part(c, 1, row("d", "a", "1/1", "ClusterIP", 1)))
	}
	g := New(testSpec, names)
	out := g.Update(parts)

	require.Len(t, out.Upserts, 1)
	f := out.Upserts[0].Fields
	assert.Equal(t, "100", f[0])
	assert.Equal(t, "c000|c001|c002|c003|c004|+95", f[1])
	assert.Equal(t, "c000(1/1)|c001(1/1)|c002(1/1)|c003(1/1)|c004(1/1)|+95", f[2])
}

// What counts is the clusters that have the object.
func TestClusterCountSaysWhatItDoesNotKnow(t *testing.T) {
	g := New(testSpec, []string{"east", "west", "north"})
	id := GroupID(Key{NS: "d", Name: "a"})
	parts := []Part{
		part("east", 1, row("d", "a", "1/1", "ClusterIP", 1)),
		part("west", 1, row("d", "a", "1/1", "ClusterIP", 1)),
		part("north", 1),
	}
	assert.Equal(t, "2", byID(g.Update(parts).Upserts)[id].Fields[0])

	parts[2] = Part{Cluster: "north", State: PartUnknown}
	assert.Equal(t, "2?", byID(g.Update(parts).Upserts)[id].Fields[0])
}

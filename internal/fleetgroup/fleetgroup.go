// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package fleetgroup folds the tables of the clusters of a fleet into one whose
// rows stand for an object on every cluster that has it.
//
// It is a layer of its own: it knows rows and headers, not how they were listed
// nor how they are shown.
package fleetgroup

import (
	"slices"
	"sort"
	"sync"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tview"
)

// Key identifies an object across clusters.
type Key struct {
	NS, Name string
}

// GroupID returns the ID of the row standing for an object.
func GroupID(k Key) string {
	return client.GroupFQN(client.FQN(k.NS, k.Name))
}

// KeyOf returns the key of the object a row ID names, whatever cluster
// qualifies it.
func KeyOf(rowID string) Key {
	ns, n := client.Namespaced(rowID)

	return Key{NS: ns, Name: n}
}

// PartState tells how a cluster takes part in a table.
type PartState int

const (
	// PartListed means the cluster was listed, and its rows are current.
	PartListed PartState = iota
	// PartStale means the cluster could not be listed, the rows it holds are those
	// of the last time it was.
	PartStale
	// PartUnknown means the cluster has no rows to show: it is not listed yet, is
	// down, forbidden or does not know the resource.
	PartUnknown
)

// Delta is what changed between two versions of the rows of a part.
type Delta struct {
	// From is the version the delta applies to.
	From uint64
	// Changed holds the rows that were added or changed, as the part has them,
	// so that applying the delta needs no look at the rows of the part. Deleted
	// holds the IDs of the rows removed.
	Changed model1.Rows
	Deleted []string
}

// Part is what a cluster holds of the table. The rows are never modified.
type Part struct {
	Cluster string
	State   PartState
	Header  model1.Header
	Rows    model1.Rows
	// Ver changes when the rows do, and HVer when the header does.
	Ver, HVer uint64
	// Delta, if set, tells how the rows differ from those of version Delta.From.
	Delta *Delta
}

// AggFunc reduces what a column holds on each cluster to one cell.
type AggFunc = model1.AggFunc

// Spec tells how the parts are folded.
type Spec struct {
	// GroupSpec reduces columns by name, and names the one whose value on each
	// cluster is shown beside the name of the cluster, in the BY-CLUSTER column.
	// A column with no reducer is given model1.Default.
	model1.GroupSpec
	// ClusterPos is where the CLUSTERS column goes, see model1.WithClusterCol.
	ClusterPos int
	// Aliases are what clusters are called on screen, if not by their names.
	Aliases map[string]string
}

// Same tells if two specs fold the same way. The reducers are not looked at: they
// follow from the resource, and a change in the columns is a change of header.
func (s Spec) Same(o Spec) bool {
	if s.Breakdown != o.Breakdown || s.ClusterPos != o.ClusterPos || len(s.Aliases) != len(o.Aliases) {
		return false
	}
	for k, v := range s.Aliases {
		if w, ok := o.Aliases[k]; !ok || w != v {
			return false
		}
	}

	return true
}

// Output is what an update changes in the table of groups.
type Output struct {
	Header model1.Header
	// Reset tells that the table is to be replaced by Upserts, as the header,
	// or the clusters, changed.
	Reset   bool
	Upserts model1.Rows
	Deleted []string
}

// MemberState tells how a cluster stands for an object.
type MemberState int

const (
	// Present means the cluster has the object.
	Present MemberState = iota
	// Stale means the cluster has the object as of the last time it was listed.
	Stale
	// Absent means the cluster was listed and has no such object.
	Absent
	// Unknown means the cluster has not been listed, or could not be and had no
	// row of the object when it was.
	Unknown
)

// Member is what a cluster holds of an object.
type Member struct {
	Cluster string
	// Key is the strongly-typed key of the object on this cluster.
	Key RowKey
	// ID is the cluster qualified path of the object.
	ID    string
	State MemberState
	// Row is the row of the cluster, as the cluster lists it. It is blank unless
	// the member is Present or Stale.
	Row model1.Row
}

// stats counts the work updates did. Tests read it to tell how much was done.
type stats struct {
	// rebuilds counts the updates that started from scratch.
	rebuilds int
	// skipped counts the parts that did not change.
	skipped int
	// deltas counts the parts applied from the delta they came with, and diffs
	// those compared with what was seen of them.
	deltas, diffs int
	// compared counts the rows looked at to tell what changed.
	compared int
	// aggregated counts the groups that were reduced again.
	aggregated int
}

// cpart is what the grouper knows of a cluster.
type cpart struct {
	state     PartState
	ver, hver uint64
	// seen tells that rows holds the rows of a part, which may be none.
	seen bool
	rows map[string]model1.Row
}

// group is an object, and what each cluster holds of it.
type group struct {
	// mem holds the row of each cluster, if it has one. Rows are held by value:
	// a pointer into the rows of a part would keep every version of them alive.
	mem []slot
	n   int
	// out is the row last given out.
	out     model1.Row
	emitted bool
}

// slot is the row a cluster holds of an object, if it holds one.
type slot struct {
	row model1.Row
	ok  bool
}

// layout is how columns of the clusters are laid out in the table of groups.
type layout struct {
	// key lists, for every cluster that has a part to show, its header version.
	key   []hkey
	union model1.Header
	// inv tells, for each cluster, where each column of the union is in its
	// rows: -1 where it has none. It is nil for clusters with no part to show.
	inv    [][]int
	out    model1.Header
	pos    int
	outIdx []int
	aggs   []AggFunc
	ageCol int
	byCol  int
	// extra is the number of columns that follow the count of clusters.
	extra int
}

type hkey struct {
	cluster int
	hver    uint64
}

// Grouper folds the parts of the clusters into rows, one per object, and keeps
// them up to date at a cost that follows what changed.
type Grouper struct {
	spec Spec

	mx          sync.RWMutex
	clusters    []string
	clusterIdx  map[string]int
	lay         *layout
	cs          []*cpart
	groups      map[string]*group
	maybeGroups map[string]struct{}
	stats       stats

	// scratch space of the reductions.
	vals    []string
	present []bool
}

// New returns a grouper of the clusters, which are in fleet order.
func New(spec Spec, clusters []string) *Grouper {
	g := &Grouper{spec: spec}
	g.setClusters(clusters)

	return g
}

// Spec returns the spec the grouper folds by.
func (g *Grouper) Spec() Spec {
	return g.spec
}

// Len returns the number of groups.
func (g *Grouper) Len() int {
	g.mx.RLock()
	defer g.mx.RUnlock()

	return len(g.groups)
}

// Members returns what each cluster, in fleet order, holds of the object a
// group stands for. It tells if there is such a group.
func (g *Grouper) Members(id string) ([]Member, bool) {
	g.mx.RLock()
	defer g.mx.RUnlock()

	gr, ok := g.groups[id]
	if !ok || gr.n == 0 {
		return nil, false
	}
	plain := ParseRowKey(id)
	out := make([]Member, len(g.clusters))
	for ci, name := range g.clusters {
		k := SingleRowKey(name, plain.NS, plain.Name)
		m := Member{Cluster: name, Key: k, ID: k.String()}
		c := g.cs[ci]
		switch {
		case !c.seen:
			m.State = Unknown
		case gr.mem[ci].ok:
			m.State, m.Row = Present, gr.mem[ci].row
			rk := ParseRowKey(m.Row.ID)
			rk.Cluster = name
			rk.Kind = RowKindSingle
			m.Key = rk
			m.ID = rk.String()
			if c.state == PartStale {
				m.State = Stale
			}
		case g.uncertain(ci):
			m.State = Unknown
		default:
			m.State = Absent
		}
		out[ci] = m
	}

	return out, true
}

func (g *Grouper) setClusters(names []string) {
	g.clusters = slices.Clone(names)
	g.clusterIdx = make(map[string]int, len(names))
	g.cs = make([]*cpart, len(names))
	for i, name := range names {
		g.clusterIdx[name] = i
		g.cs[i] = &cpart{state: PartUnknown}
	}
	g.groups = make(map[string]*group)
	g.maybeGroups = make(map[string]struct{})
	g.lay = nil
	g.vals = make([]string, len(names))
	g.present = make([]bool, len(names))
}

// Update takes the parts of the clusters, in fleet order, and returns what
// changed in the table of groups since the last update.
//
// A part whose version did not change costs nothing. One that comes with a
// delta to the version seen only has the rows of the delta looked at, otherwise
// it is compared with what was seen of it. Only the groups of the rows that
// changed are reduced again. A change of header, of the clusters, or of which of
// them have rows to show, starts over and tells the table is to be replaced.
// A cluster whose state changes alone changes no row.
func (g *Grouper) Update(parts []Part) Output {
	g.mx.Lock()
	defer g.mx.Unlock()

	names := make([]string, len(parts))
	for i := range parts {
		names[i] = parts[i].Cluster
	}
	force := g.lay == nil
	if !slices.Equal(names, g.clusters) {
		g.setClusters(names)
		force = true
	}
	if key := keyOf(parts); force || !slices.Equal(key, g.lay.key) {
		nl := g.buildLayout(parts, key)
		if force || !g.compatible(nl) {
			force = true
		}
		g.lay = nl
	}
	if force {
		return g.rebuild(parts)
	}

	return g.incremental(parts)
}

func keyOf(parts []Part) []hkey {
	var key []hkey
	for i := range parts {
		if parts[i].State != PartUnknown {
			key = append(key, hkey{cluster: i, hver: parts[i].HVer})
		}
	}

	return key
}

func (g *Grouper) buildLayout(parts []Part, key []hkey) *layout {
	l := &layout{key: key, inv: make([][]int, len(parts)), ageCol: -1, byCol: -1}
	hh := make([]model1.Header, len(key))
	for i, k := range key {
		hh[i] = parts[k.cluster].Header
	}
	if len(hh) == 0 {
		return l
	}
	union, dst := model1.UnionHeaders(hh)
	l.union = union
	for i, k := range key {
		inv := make([]int, len(union))
		for j := range inv {
			inv[j] = -1
		}
		for local, u := range dst[i] {
			inv[u] = local
		}
		l.inv[k.cluster] = inv
	}

	// Where each column of the union goes in the table: behind the cluster
	// column, and behind the one that breaks it down.
	// The count is what shows. The names of the clusters, and what they say
	// of the object, are for wide tables: there can be a hundred of them.
	hdr, pos := model1.WithClusterCol(union, dst, hh, g.spec.ClusterPos, model1.HeaderColumn{
		Name:  model1.ClustersColName,
		Attrs: model1.Attrs{Align: tview.AlignRight},
	})
	l.pos = pos
	extra := []model1.HeaderColumn{{Name: model1.ClusterNamesColName, Attrs: model1.Attrs{Wide: true, Clusters: true}}}
	if bj, ok := union.IndexOf(g.spec.Breakdown, true); ok && g.spec.Breakdown != "" {
		l.byCol = bj
		extra = append(extra, model1.HeaderColumn{Name: model1.ByClusterColName, Attrs: model1.Attrs{Wide: true, Clusters: true}})
	}
	hdr = slices.Insert(hdr, pos+1, extra...)
	l.extra = len(extra)
	l.out = hdr
	l.outIdx = make([]int, len(union))
	l.aggs = make([]AggFunc, len(union))
	for j := range union {
		l.outIdx[j] = j
		if j >= pos {
			l.outIdx[j] += 1 + l.extra
		}
		l.aggs[j] = model1.Default
		if f, ok := g.spec.Aggs[union[j].Name]; ok && f != nil {
			l.aggs[j] = f
		}
		if union[j].Name == "AGE" {
			l.ageCol = j
		}
	}

	return l
}

// compatible tells if the rows seen stay as they are when going to a layout.
func (g *Grouper) compatible(nl *layout) bool {
	old := g.lay
	if old.out.Diff(nl.out) || old.pos != nl.pos {
		return false
	}
	for ci := range nl.inv {
		if old.inv[ci] != nil && nl.inv[ci] != nil && !slices.Equal(old.inv[ci], nl.inv[ci]) {
			return false
		}
	}

	return true
}

func (g *Grouper) rebuild(parts []Part) Output {
	g.stats.rebuilds++
	g.groups = make(map[string]*group)
	g.maybeGroups = make(map[string]struct{})
	dirty := make(map[string]struct{})
	for ci := range parts {
		p := &parts[ci]
		c := g.cs[ci]
		*c = cpart{state: p.State}
		if p.State == PartUnknown {
			continue
		}
		c.rows = make(map[string]model1.Row, len(p.Rows))
		c.ver, c.hver, c.seen = p.Ver, p.HVer, true
		for i := range p.Rows {
			g.setRow(ci, &p.Rows[i], dirty)
		}
		g.stats.compared += len(p.Rows)
	}
	out := g.flush(dirty)
	out.Reset = true

	return out
}

func (g *Grouper) incremental(parts []Part) Output {
	dirty := make(map[string]struct{})
	for ci := range parts {
		p := &parts[ci]
		c := g.cs[ci]
		if c.state != p.State {
			// Full Update() maintains strict equivalence with rebuild(), including
			// updating uncertain '?' markers across groups. For O(C) single-row
			// incremental updates without sweeping all groups, use SetClusterState,
			// ApplyRowDelta, and DeleteRowDelta.
			for id := range g.groups {
				dirty[id] = struct{}{}
			}
		}
		c.state = p.State
		if p.State == PartUnknown {
			g.clear(ci, dirty)
			continue
		}
		switch {
		case c.seen && c.ver == p.Ver:
			g.stats.skipped++
		case c.seen && p.Delta != nil && p.Delta.From == c.ver:
			g.applyDelta(ci, p, dirty)
		default:
			g.diffPart(ci, p, dirty)
		}
		c.ver, c.hver, c.seen = p.Ver, p.HVer, true
	}

	return g.flush(dirty)
}

// markClusterStateChange marks the groups affected by cluster ci changing
// state: its own, and those whose doubt about what it holds changes with it.
func (g *Grouper) markClusterStateChange(ci int, prev, next PartState, dirty map[string]struct{}) {
	c := g.cs[ci]
	for id := range c.rows {
		dirty[GroupID(KeyOf(id))] = struct{}{}
	}
	uncertain := func(s PartState) bool { return s == PartStale || s == PartUnknown }
	switch {
	case uncertain(next) && !uncertain(prev):
		// A cluster that may hold more than it shows puts every group in
		// doubt, those it has no row of first: their absence is no longer
		// certain. There is no smaller set to mark.
		for gid := range g.groups {
			dirty[gid] = struct{}{}
		}
	case uncertain(prev) && !uncertain(next):
		// Back to certain: only the groups that were in doubt change.
		for gid := range g.maybeGroups {
			dirty[gid] = struct{}{}
		}
	}
}

// ApplyRowDelta performs an O(C) single-row upsert for one cluster without
// scanning other clusters or rebuilding unrelated groups.
func (g *Grouper) ApplyRowDelta(cluster string, row model1.Row) Output {
	g.mx.Lock()
	defer g.mx.Unlock()

	if g.lay == nil {
		return Output{}
	}
	ci, ok := g.clusterIdx[cluster]
	if !ok {
		return Output{}
	}
	c := g.cs[ci]
	if c.rows == nil {
		c.rows = make(map[string]model1.Row)
	}
	c.seen = true
	if old, exists := c.rows[row.ID]; exists && sameRow(&old, &row) {
		return Output{Header: g.lay.out}
	}
	dirty := make(map[string]struct{}, 1)
	g.setRow(ci, &row, dirty)
	c.ver++

	return g.flush(dirty)
}

// DeleteRowDelta performs an O(C) single-row deletion for one cluster without
// scanning other clusters or rebuilding unrelated groups.
func (g *Grouper) DeleteRowDelta(cluster string, rowID string) Output {
	g.mx.Lock()
	defer g.mx.Unlock()

	if g.lay == nil {
		return Output{}
	}
	ci, ok := g.clusterIdx[cluster]
	if !ok {
		return Output{}
	}
	dirty := make(map[string]struct{}, 1)
	g.dropRow(ci, rowID, dirty)
	if len(dirty) == 0 {
		return Output{Header: g.lay.out}
	}
	g.cs[ci].ver++

	return g.flush(dirty)
}

// SetClusterState updates one cluster's state incrementally, marking only the
// groups that cluster owns (and uncertain groups on recovery) dirty.
func (g *Grouper) SetClusterState(cluster string, state PartState) Output {
	g.mx.Lock()
	defer g.mx.Unlock()

	if g.lay == nil {
		return Output{}
	}
	ci, ok := g.clusterIdx[cluster]
	if !ok {
		return Output{}
	}
	c := g.cs[ci]
	if c.state == state {
		return Output{Header: g.lay.out}
	}
	dirty := make(map[string]struct{}, len(c.rows))
	g.markClusterStateChange(ci, c.state, state, dirty)
	c.state = state
	if state == PartUnknown {
		g.clear(ci, dirty)
	}

	return g.flush(dirty)
}

// clear forgets the rows of a cluster.
func (g *Grouper) clear(ci int, dirty map[string]struct{}) {
	c := g.cs[ci]
	for id := range c.rows {
		g.dropRow(ci, id, dirty)
	}
	*c = cpart{state: c.state}
}

func (g *Grouper) applyDelta(ci int, p *Part, dirty map[string]struct{}) {
	g.stats.deltas++
	g.stats.compared += len(p.Delta.Changed) + len(p.Delta.Deleted)
	for _, id := range p.Delta.Deleted {
		g.dropRow(ci, id, dirty)
	}
	for i := range p.Delta.Changed {
		g.setRow(ci, &p.Delta.Changed[i], dirty)
	}
}

func (g *Grouper) diffPart(ci int, p *Part, dirty map[string]struct{}) {
	g.stats.diffs++
	g.stats.compared += len(p.Rows)
	c := g.cs[ci]
	if c.rows == nil {
		c.rows = make(map[string]model1.Row, len(p.Rows))
	}
	next := make(map[string]model1.Row, len(p.Rows))
	for i := range p.Rows {
		next[p.Rows[i].ID] = p.Rows[i]
	}
	for id, r := range next {
		if old, ok := c.rows[id]; !ok || !sameRow(&old, &r) {
			g.setRow(ci, &r, dirty)
		}
	}
	var gone []string
	for id := range c.rows {
		if _, ok := next[id]; !ok {
			gone = append(gone, id)
		}
	}
	for _, id := range gone {
		g.dropRow(ci, id, dirty)
	}
}

func sameRow(a, b *model1.Row) bool {
	return a.Age.Equal(b.Age) && a.Fields.Equal(b.Fields)
}

func (g *Grouper) setRow(ci int, r *model1.Row, dirty map[string]struct{}) {
	gid := GroupID(KeyOf(r.ID))
	gr, ok := g.groups[gid]
	if !ok {
		gr = &group{mem: make([]slot, len(g.clusters))}
		g.groups[gid] = gr
	}
	if !gr.mem[ci].ok {
		gr.n++
	}
	gr.mem[ci] = slot{row: *r, ok: true}
	g.cs[ci].rows[r.ID] = *r
	dirty[gid] = struct{}{}
}

func (g *Grouper) dropRow(ci int, id string, dirty map[string]struct{}) {
	c := g.cs[ci]
	if _, ok := c.rows[id]; !ok {
		return
	}
	delete(c.rows, id)
	gid := GroupID(KeyOf(id))
	if gr, ok := g.groups[gid]; ok && gr.mem[ci].ok {
		gr.mem[ci] = slot{}
		gr.n--
	}
	dirty[gid] = struct{}{}
}

// flush reduces the dirty groups again, and returns what of them changed.
func (g *Grouper) flush(dirty map[string]struct{}) Output {
	out := Output{Header: g.lay.out}
	ids := make([]string, 0, len(dirty))
	for id := range dirty {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		gr := g.groups[id]
		if gr == nil {
			continue
		}
		if gr.n == 0 {
			delete(g.groups, id)
			delete(g.maybeGroups, id)
			if gr.emitted {
				out.Deleted = append(out.Deleted, id)
			}
			continue
		}
		g.stats.aggregated++
		row := g.aggregate(id, gr)
		if gr.emitted && gr.out.Age.Equal(row.Age) && gr.out.Fields.Equal(row.Fields) {
			continue
		}
		gr.out, gr.emitted = row, true
		out.Upserts = append(out.Upserts, row)
	}

	return out
}

// aggregate makes the row of a group out of the rows of its members. A cluster
// that has no rows to show is not one that lacks the object: its name carries a
// question mark, and what is added up is of the clusters known and says so.
func (g *Grouper) aggregate(id string, gr *group) model1.Row {
	l := g.lay
	fields := make(model1.Fields, len(l.out))
	for j := range l.union {
		for ci := range gr.mem {
			m := &gr.mem[ci]
			g.present[ci], g.vals[ci] = false, ""
			if !m.ok {
				if g.uncertain(ci) {
					g.vals[ci] = model1.Unknown
				}
				continue
			}
			if len(l.inv[ci]) == 0 || l.inv[ci][j] < 0 || l.inv[ci][j] >= len(m.row.Fields) {
				// The cluster has the object, but not what this column says of
				// it: a total that leaves it out says so.
				g.vals[ci] = model1.Unknown
				continue
			}
			g.present[ci], g.vals[ci] = true, m.row.Fields[l.inv[ci][j]]
		}
		fields[l.outIdx[j]] = l.aggs[j](g.vals, g.present)
	}

	var (
		oldest *model1.Row
		oldCi  int
		names  = make([]string, 0, len(gr.mem))
		by     []string
		have   int
		maybe  bool
	)
	for ci := range gr.mem {
		m := &gr.mem[ci]
		label := g.label(ci)
		if !m.ok {
			if g.uncertain(ci) {
				maybe = true
				names = append(names, label+model1.Unknown)
				if l.byCol >= 0 {
					by = append(by, label+"("+model1.Unknown+")")
				}
			}
			continue
		}
		stale := ""
		if g.cs[ci].state == PartStale {
			stale = "~"
		}
		have++
		names = append(names, label+stale)
		if l.byCol >= 0 {
			v := ""
			if i := l.inv[ci][l.byCol]; i >= 0 && i < len(m.row.Fields) {
				v = m.row.Fields[i]
			}
			if v == "" {
				v = "-"
			}
			by = append(by, label+"("+v+stale+")")
		}
		if oldest == nil || (!m.row.Age.IsZero() && (oldest.Age.IsZero() || m.row.Age.Before(oldest.Age))) {
			oldest, oldCi = &m.row, ci
		}
	}
	if l.ageCol >= 0 && oldest != nil {
		if i := l.inv[oldCi][l.ageCol]; i >= 0 && i < len(oldest.Fields) {
			fields[l.outIdx[l.ageCol]] = oldest.Fields[i]
		}
	}
	if maybe {
		g.maybeGroups[id] = struct{}{}
	} else {
		delete(g.maybeGroups, id)
	}
	fields[l.pos] = model1.ClusterCount(have, maybe)
	fields[l.pos+1] = model1.CapNames(names)
	if l.byCol >= 0 {
		fields[l.pos+2] = model1.CapNames(by)
	}

	row := model1.Row{ID: id, Fields: fields}
	if oldest != nil {
		row.Age = oldest.Age
	}

	return row
}

// uncertain tells that a cluster that holds no row of an object may still have
// it: it has no rows to show, or those it shows are old. This costs nothing per
// row, it is read off the state of the cluster; a cluster that changes state
// has all its groups aggregated again, as it always did.
func (g *Grouper) uncertain(ci int) bool {
	st := g.cs[ci].state

	return st == PartUnknown || st == PartStale
}

func (g *Grouper) label(ci int) string {
	if a, ok := g.spec.Aliases[g.clusters[ci]]; ok && a != "" {
		return a
	}

	return g.clusters[ci]
}

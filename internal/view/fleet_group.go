// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleetgroup"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
)

const (
	wordOn  = "on"
	wordOff = "off"
)

// groupChoice is what the user chose for the session: unset until they did.
type groupChoice struct {
	v atomic.Int32
}

const (
	groupUnset int32 = iota
	groupOn
	groupOff
)

func (c *groupChoice) set(on bool) {
	if on {
		c.v.Store(groupOn)
		return
	}
	c.v.Store(groupOff)
}

// grouping returns true if the tables of the fleet show a row per object, and
// not per cluster. A single cluster has no such thing.
func (a *App) grouping() bool {
	if !a.isFleet() {
		return false
	}
	switch a.groupPick.v.Load() {
	case groupOn:
		return true
	case groupOff:
		return false
	default:
		return a.Config.K9s.FleetGrouped()
	}
}

// groupable returns true if the rows of a resource can be folded across the
// clusters of a fleet. Only the resources whose renderer knows how are: the
// others stay a row per cluster, with their actions.
func (a *App) groupable(gvr *client.GVR) bool {
	return a.isFleet() && model.IsClusterResource(gvr) && model.HasGroupSpec(gvr) &&
		fleetgroup.Groupable(gvr, a.Config.K9s.FleetUngrouped())
}

// setGrouping makes the views of the session show a row per object, or per
// cluster.
func (a *App) setGrouping(on bool) {
	a.groupPick.set(on)
}

// groupCtx asks a model that lists a resource across the fleet for a row per
// object, if that is what the session shows and the resource has such rows.
// Only a view of the resource itself does: one of what hangs from an object is
// about the clusters of that object.
func (a *App) groupCtx(ctx context.Context) context.Context {
	gvr, ok := ctx.Value(internal.KeyGVR).(*client.GVR)
	if !ok || !a.grouping() || !a.groupable(gvr) {
		return ctx
	}
	if p, _ := ctx.Value(internal.KeyPath).(string); p != "" {
		return ctx
	}
	spec := &fleetgroup.Spec{Aliases: a.Config.FleetSelection().Aliases}

	return context.WithValue(ctx, internal.KeyFleetGroup, spec)
}

// groupActions binds the key that toggles grouping on views that can be grouped.
// It is bound before the keys of the view itself, which may take it over.
func (b *Browser) groupActions(aa *ui.KeyActions) {
	if b.Path != "" || b.Pin() != "" || !b.app.groupable(b.GVR()) {
		return
	}
	aa.Add(ui.KeyShiftG, ui.NewKeyActionWithOpts("Group Clusters", b.toggleGroupingCmd, ui.ActionOpts{Visible: true, Groups: ui.GroupPass}))
}

// actionNames tells what the actions of a table are called, by key.
func actionNames(aa *ui.KeyActions) map[tcell.Key]string {
	out := make(map[tcell.Key]string, aa.Len())
	aa.Range(func(k tcell.Key, ka ui.KeyAction) { out[k] = ka.Description })

	return out
}

// guardGroupRows has every action of a view that is not about rows refuse a row
// that stands for several clusters, whatever the view makes of it: what a view
// adds later is covered as well, unless it says it is fine with such rows. What
// the table has of its own, which known names, is about the table.
func (b *Browser) guardGroupRows(aa *ui.KeyActions, known map[tcell.Key]string) {
	type bound struct {
		key tcell.Key
		act ui.KeyAction
	}
	var guarded []bound
	aa.Range(func(k tcell.Key, ka ui.KeyAction) {
		if ka.Opts.Groups != ui.GroupRefuse || ka.Opts.Shared || ka.Action == nil {
			return
		}
		if name, ok := known[k]; ok && name == ka.Description {
			return
		}
		do := ka.Action
		ka.Action = func(evt *tcell.EventKey) *tcell.EventKey {
			// The selection is read once: it can change under the action.
			if id, ok := firstGroupRow(b.GetSelectedItems()); ok {
				b.app.refuseGroupRow(ka.Description, id)

				return nil
			}

			return do(evt)
		}
		guarded = append(guarded, bound{k, ka})
	})
	for _, g := range guarded {
		aa.Add(g.key, g.act)
	}
}

// firstGroupRow returns the first of the IDs that is that of a group row.
func firstGroupRow(ids []string) (string, bool) {
	i := slices.IndexFunc(ids, client.IsGroupFQN)
	if i < 0 {
		return "", false
	}

	return ids[i], true
}

// groupDropOrder lists the columns of a table of groups to leave out, the first
// ones first, when it is wider than the screen. What names the object, how it
// fares and where is never left out. The wide columns that name the clusters are
// not here, the user asked for them.
var groupDropOrder = []string{
	"EXTERNAL-IP", "CLUSTER-IP", "AVAILABLE", "UP-TO-DATE", "CURRENT", "VS", ageCol,
}

// groupFit is which columns of a table of groups are left out to fit the screen.
// It is measured when the width or the columns change, and when the table is
// shown again from scratch: an event that changes a row costs no measuring.
type groupFit struct {
	mx     sync.Mutex
	width  int
	key    string
	hidden []string
	// stale tells that what is shown is to be measured again.
	stale bool
	// measured counts the times the table was measured.
	measured int
	// grouped tells that the table last shown was one of groups.
	grouped bool
}

// fit leaves out of the header of data the columns that don't fit. It does
// nothing to a table that is not one of groups.
func (f *groupFit) fit(data *model1.TableData, width int) {
	hdr := data.Header()
	_, grouped := hdr.IndexOf(model1.ClustersColName, true)

	f.mx.Lock()
	defer f.mx.Unlock()
	// A table that is not of groups has nothing to fit again when the screen
	// changes, see resized.
	f.grouped = grouped
	if !grouped {
		return
	}
	key := strings.Join(data.ColumnNames(true), "\x00")
	if f.stale || width != f.width || key != f.key {
		f.width, f.key, f.hidden = width, key, hiddenToFit(data, width)
		f.stale = false
		f.measured++
	}
	for _, name := range f.hidden {
		if i, ok := hdr.IndexOf(name, true); ok {
			hdr[i].Hide = true
		}
	}
}

// invalidate has the next table measured again.
func (f *groupFit) invalidate() {
	f.mx.Lock()
	defer f.mx.Unlock()
	f.stale = true
}

// forget tells that what is shown is not a table of groups, for the view
// stopped being one.
func (f *groupFit) forget() {
	f.mx.Lock()
	defer f.mx.Unlock()
	f.grouped = false
}

// resized tells that a table was measured for another width.
func (f *groupFit) resized(width int) bool {
	f.mx.Lock()
	defer f.mx.Unlock()

	return f.grouped && f.width != width
}

// hiddenToFit tells which of the columns of groupDropOrder to leave out of a
// table for it to fit the width, if it is known.
func hiddenToFit(data *model1.TableData, width int) []string {
	hdr := data.Header()
	if width <= 0 {
		return nil
	}
	widths := columnWidths(data)
	total := 0
	for i := range hdr {
		// What is not shown takes no room.
		if hdr[i].Wide || hdr[i].Hide || client.IsNamespaced(data.GetNamespace()) && hdr[i].Name == "NAMESPACE" {
			continue
		}
		total += widths[i]
	}

	var out []string
	for _, name := range groupDropOrder {
		if total <= width {
			break
		}
		if i, ok := hdr.IndexOf(name, true); ok && !hdr[i].Wide && !hdr[i].Hide {
			out = append(out, name)
			total -= widths[i]
		}
	}

	return out
}

// groupWidth is the width a table of groups has: what the table was last drawn
// with, which is less than the screen where something else shares it, like the
// agent panel. Before it is drawn the table is taken to fill the screen, but for
// its frame and padding, which take 4 columns.
func (b *Browser) groupWidth() int {
	if w := int(b.drawW.Load()); w > 0 {
		return w
	}

	return b.app.ScreenWidth() - 4
}

// fitGroups leaves out of the table of a view the columns of a table of groups
// that don't fit the screen. A table of a row per cluster, or of one cluster,
// is left as it is. The table runs it on all it decorates, see SetFitFn.
func (b *Browser) fitGroups(data *model1.TableData) {
	if b.Pin() != "" || !b.app.groupable(b.GVR()) {
		b.gfit.forget()

		return
	}
	b.gfit.fit(data, b.groupWidth())
}

// Draw shows the table again where the screen changed its width since the table
// was fit to it: nothing else tells that a table that does not change needs it.
func (b *Browser) Draw(screen tcell.Screen) {
	_, _, w, _ := b.GetInnerRect()
	b.drawW.Store(int32(w))
	if b.gfit.resized(b.groupWidth()) {
		b.Refresh()
	}
	b.Table.Draw(screen)
}

// toggleGroupingCmd switches the view between a row per object and a row per
// cluster, for the session.
func (b *Browser) toggleGroupingCmd(*tcell.EventKey) *tcell.EventKey {
	a := b.app
	on := !a.grouping()
	a.setGrouping(on)
	a.restartTopView()
	if on {
		a.Flash().Info("Rows are grouped across clusters")
	} else {
		a.Flash().Info("Rows are shown per cluster")
	}

	return nil
}

// fleetMode runs `fleet mode on|off`: it tells whether the tables of a fleet
// show a row per object, and keeps the answer in the config.
func (a *App) fleetMode(args []string) error {
	if len(args) != 1 {
		return errors.New("invalid command. Use `fleet mode on` or `fleet mode off`")
	}
	var on bool
	switch strings.ToLower(args[0]) {
	case wordOn:
		on = true
	case wordOff:
	default:
		return fmt.Errorf("invalid mode %q. Use `fleet mode on` or `fleet mode off`", args[0])
	}
	a.setGrouping(on)
	err := a.Config.SetFleetGrouped(on)
	a.refreshViews()
	if on {
		a.Flash().Info("Rows are grouped across clusters")
	} else {
		a.Flash().Info("Rows are shown per cluster")
	}

	return err
}

// member is the object of a group on one cluster.
type member struct {
	// Cluster is the name of the cluster.
	Cluster string
	// Path is the cluster qualified path of the object on it.
	Path  string
	State fleetgroup.MemberState
}

// has tells that the cluster has the object, as of when it was last listed.
func (m member) has() bool {
	return m.State == fleetgroup.Present || m.State == fleetgroup.Stale
}

// groupTarget is what a group row resolves to: the object it stands for, on
// the clusters that may have it. It is resolved once from the table model, and
// is what the actions that read a group row are given: none works from the
// clusters a row names, or from its path.
type groupTarget struct {
	// Path is the plain ns/name path of the object.
	Path string
	// Members are the clusters that have the object, or may have it: one that
	// could not be asked is there, with that said by its state. They are in
	// fleet order. A cluster known not to have the object is not.
	Members []member
}

// groupTargetOf resolves a group row of the model of a table. It tells if the table has such
// a row.
func groupTargetOf(tm any, id string) (groupTarget, bool) {
	m, ok := tm.(interface {
		GroupMembers(string) ([]fleetgroup.Member, bool)
	})
	if !ok || !client.IsGroupFQN(id) {
		return groupTarget{}, false
	}
	mm, found := m.GroupMembers(id)
	if !found {
		return groupTarget{}, false
	}
	g := groupTarget{Path: client.GroupPath(id)}
	for i := range mm {
		if mm[i].State == fleetgroup.Absent {
			continue
		}
		g.Members = append(g.Members, member{Cluster: mm[i].Cluster, Path: mm[i].ID, State: mm[i].State})
	}

	return g, true
}

// have returns the members that have the object.
func (g groupTarget) have() []member {
	return slices.DeleteFunc(slices.Clone(g.Members), func(m member) bool { return !m.has() })
}

// clusters names the clusters that have the object.
func (g groupTarget) clusters() []string {
	var out []string
	for _, m := range g.have() {
		out = append(out, m.Cluster)
	}

	return out
}

// groupClusters names the clusters that have the object a group row stands for.
func groupClusters(t *Table, id string) []string {
	g, _ := groupTargetOf(t.GetModel(), id)

	return g.clusters()
}

// memberCursor steps through the clusters that have an object: it is where a
// view of one of them knows which, and how many there are.
type memberCursor struct {
	members []member
	at      int
}

// newMemberCursor returns a cursor on the first of the members.
func newMemberCursor(mm []member) *memberCursor {
	return &memberCursor{members: mm}
}

// Current returns the member the cursor is on.
func (c *memberCursor) Current() member { return c.members[c.at] }

// Len returns how many members there are.
func (c *memberCursor) Len() int { return len(c.members) }

// Step moves to the next member, or the previous one if d is negative, and
// goes around.
func (c *memberCursor) Step(d int) member {
	n := len(c.members)
	c.at = ((c.at+d)%n + n) % n

	return c.Current()
}

// Tag tells where the cursor is: 2/3.
func (c *memberCursor) Tag() string {
	return fmt.Sprintf("%d/%d", c.at+1, len(c.members))
}

// refuseGroupRow flashes that an action can't be done on a row that stands for
// several clusters, if the path is one. It is for the actions that open a view
// of their own, that would be left to fail with it.
func (a *App) refuseGroupRow(action, path string) bool {
	if !client.IsGroupFQN(path) {
		return false
	}
	a.Flash().Err(&client.GroupRowError{ID: path, Action: action})

	return true
}

// groupRowMsg words the error of acting on a group row for the screen. It is
// where every action that refuses such a row is told the same way.
func (*App) groupRowMsg(err error) (string, bool) {
	var gre *client.GroupRowError
	if !errors.As(err, &gre) {
		return "", false
	}
	action := gre.Action
	if action == "" {
		action = "This"
	}

	return strings.ToUpper(action[:1]) + action[1:] + " acts on one cluster: Shift-G shows a row per cluster", true
}

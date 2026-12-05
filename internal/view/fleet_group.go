// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleetgroup"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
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
// clusters of a fleet.
func (a *App) groupable(gvr *client.GVR) bool {
	return a.isFleet() && model.IsClusterResource(gvr) && fleetgroup.Groupable(gvr, a.Config.K9s.FleetUngrouped())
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
	aa.Add(ui.KeyShiftG, ui.NewKeyActionWithOpts("Group Clusters", b.toggleGroupingCmd, ui.ActionOpts{Visible: true, OnGroups: true}))
}

// guardGroupRows has every action of a view that is not about rows refuse a row
// that stands for several clusters, whatever the view makes of it: what a view
// adds later is covered as well, unless it says it is fine with such rows.
func (b *Browser) guardGroupRows(aa *ui.KeyActions) {
	type bound struct {
		key tcell.Key
		act ui.KeyAction
	}
	var guarded []bound
	aa.Range(func(k tcell.Key, ka ui.KeyAction) {
		if ka.Opts.OnGroups || ka.Opts.Shared || ka.Action == nil {
			return
		}
		do := ka.Action
		ka.Action = func(evt *tcell.EventKey) *tcell.EventKey {
			if i := slices.IndexFunc(b.GetSelectedItems(), client.IsGroupFQN); i >= 0 {
				b.app.refuseGroupRow(b.GetSelectedItems()[i])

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

// groupDropOrder lists the columns of a table of groups to leave out, the first
// ones first, when it is wider than the screen. What names the object, how it
// fares and where is never left out.
var groupDropOrder = []string{
	"BY-CLUSTER", "EXTERNAL-IP", "CLUSTER-IP", "AVAILABLE", "UP-TO-DATE", "CURRENT", "VS", "AGE",
}

// decorateGroups has a table whose rows are groups leave out the columns that
// don't fit the width of the screen, and the others be as they are.
func (b *Browser) decorateGroups(ctx context.Context) {
	if !b.app.groupable(b.GVR()) {
		return
	}
	if _, ok := ctx.Value(internal.KeyFleetGroup).(*fleetgroup.Spec); ok {
		b.GetTable().SetDecorateFn(b.fitGroups)
		return
	}
	// Rows of a cluster each are left to the table: what decorates rows makes
	// it look for what changed in all of them.
	b.GetTable().SetDecorateFn(nil)
}

func (b *Browser) fitGroups(data *model1.TableData) {
	// The frame and its padding take 4 columns.
	fitColumns(data, b.app.ScreenWidth()-4, groupDropOrder)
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
	case "on":
		on = true
	case "off":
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

// groupClusters names the clusters that have the object a group row stands for.
func (a *App) groupClusters(t *Table, id string) []string {
	m, ok := t.GetModel().(interface {
		GroupMembers(string) ([]fleetgroup.Member, bool)
	})
	if !ok {
		return nil
	}
	mm, _ := m.GroupMembers(id)
	var out []string
	for i := range mm {
		if mm[i].State == fleetgroup.Present || mm[i].State == fleetgroup.Stale {
			out = append(out, mm[i].Cluster)
		}
	}

	return out
}

// groupInfo tells the kind of the object a group row of a table stands for, and
// how many clusters have it.
func (a *App) groupInfo(t *Table, id string) (kind string, clusters int, ok bool) {
	m, isModel := t.GetModel().(interface {
		GroupMembers(string) ([]fleetgroup.Member, bool)
	})
	if !isModel {
		return "", 0, false
	}
	mm, found := m.GroupMembers(id)
	if !found {
		return "", 0, false
	}
	for i := range mm {
		if mm[i].State == fleetgroup.Present || mm[i].State == fleetgroup.Stale {
			clusters++
		}
	}
	res, err := a.metaFor(t.GVR(), "")
	if err != nil {
		return "", 0, false
	}
	kind = strings.ToLower(res.Kind)
	if kind == "" {
		kind = strings.ToLower(res.SingularName)
	}

	return kind, clusters, true
}

// refuseGroupRow flashes why a row that stands for several clusters can't be
// acted on, if the path is one. It is for the actions that open a view of their
// own, that would be left to fail with it.
func (a *App) refuseGroupRow(path string) bool {
	if !client.IsGroupFQN(path) {
		return false
	}
	a.Flash().Err(&client.GroupRowError{ID: path})

	return true
}

// groupRowMsg words the error of acting on a group row for the screen. It is
// where every action that refuses such a row is told the same way.
func (a *App) groupRowMsg(err error) (string, bool) {
	var gre *client.GroupRowError
	if !errors.As(err, &gre) {
		return "", false
	}
	path := strings.TrimPrefix(client.GroupPath(gre.ID), client.ClusterScope+"/")
	if tv, ok := a.Content.Top().(TableViewer); ok {
		if kind, n, ok := a.groupInfo(tv.GetTable(), gre.ID); ok && kind != "" {
			return fmt.Sprintf("%s %s is on %d clusters: press Shift-G for per-cluster rows", kind, path, n), true
		}
	}

	return gre.Error(), true
}

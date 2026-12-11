// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/view/cmd"
)

// fleetChange is what an incremental selector does to the fleet.
type fleetChange struct {
	// sel is the selection once applied.
	sel config.FleetSelection
	// added and removed are the contexts that join and leave.
	added, removed []string
	// note words the change for the flash.
	note string
}

// changed returns true if the selector alters the members.
func (c *fleetChange) changed() bool {
	return len(c.added)+len(c.removed) > 0
}

// adjustFleet applies a `+a,-b` selector to the fleet the app has: the
// sessions that stay are kept, with their factories and what the views show,
// only the contexts that join are dialed and only the ones that leave closed.
// On error nothing changes.
func (a *App) adjustFleet(s *cmd.ContextSelector) error {
	known, err := a.kubeContexts()
	if err != nil {
		return err
	}
	ch, err := a.planFor(s, known)
	if err != nil {
		return err
	}

	return a.applyAdjust(ch)
}

// applyAdjust puts a planned incremental change in effect, if it changes anything.
func (a *App) applyAdjust(ch *fleetChange) error {
	if !ch.changed() {
		a.Flash().Info(ch.note)
		return nil
	}

	return a.applyChange(ch)
}

// planFor works out what an incremental selector does to the current fleet.
func (a *App) planFor(s *cmd.ContextSelector, known []string) (*fleetChange, error) {
	cur := a.currentSelection()
	ch, err := a.planAdjust(cur, known, s)
	if err != nil {
		return nil, err
	}

	return ch, config.ValidateSelection(ch.sel, known)
}

// currentSelection is the selection the app runs with. Without a fleet it is
// the one active context.
func (a *App) currentSelection() config.FleetSelection {
	cur := a.Config.FleetSelection()
	if active := a.Config.ActiveContextName(); len(cur.Contexts) == 0 && active != "" {
		cur.Contexts, cur.Current = []string{active}, active
	}

	return cur
}

// memberName turns what was typed into a context: a context of the kubeconfig
// or else the alias of a member.
func memberName(name string, known []string, cur config.FleetSelection) (string, error) {
	if slices.Contains(known, name) {
		return name, nil
	}
	for _, c := range cur.Contexts {
		if cur.Aliases[c] == name {
			return c, nil
		}
	}

	return "", fmt.Errorf("unknown context %q", name)
}

func (a *App) planAdjust(cur config.FleetSelection, known []string, s *cmd.ContextSelector) (*fleetChange, error) {
	resolve := func(names []string) ([]string, error) {
		out := make([]string, 0, len(names))
		for _, n := range names {
			c, err := memberName(n, known, cur)
			if err != nil {
				return nil, err
			}
			out = appendOnce(out, c)
		}

		return out, nil
	}
	add, err := resolve(s.Contexts)
	if err != nil {
		return nil, err
	}
	remove, err := resolve(s.Remove)
	if err != nil {
		return nil, err
	}
	for _, c := range add {
		if slices.Contains(remove, c) {
			return nil, fmt.Errorf("context %q is both added and removed", c)
		}
	}

	ch := new(fleetChange)
	var already, absent []string
	ctxs := slices.Clone(cur.Contexts)
	for _, c := range remove {
		if !slices.Contains(ctxs, c) {
			absent = append(absent, c)
			continue
		}
		ctxs = slices.DeleteFunc(ctxs, func(m string) bool { return m == c })
		ch.removed = append(ch.removed, c)
	}
	for _, c := range add {
		if slices.Contains(cur.Contexts, c) {
			already = append(already, c)
			continue
		}
		ctxs = append(ctxs, c)
		ch.added = append(ch.added, c)
	}
	if len(ctxs) == 0 {
		return nil, errors.New("can't remove every member of the fleet")
	}

	// The current context moves on to the next member when it leaves.
	current := cur.Current
	if !slices.Contains(ctxs, current) {
		current = nextMember(cur.Contexts, current, ctxs)
	}
	ch.sel = config.FleetSelection{
		Contexts: ctxs,
		Current:  current,
		Aliases:  restrictKeys(cur.Aliases, ctxs),
		Colors:   restrictKeys(cur.Colors, ctxs),
	}
	if len(ch.added)+len(ch.removed) == 0 {
		ch.sel.Name = cur.Name
	}

	label := func(c string) string { return a.labelIn(cur, c) }
	var parts []string
	if len(ch.added) > 0 {
		parts = append(parts, "Added "+joinLabels(ch.added, label))
	}
	if len(ch.removed) > 0 {
		parts = append(parts, "Removed "+joinLabels(ch.removed, label))
	}
	if current != cur.Current && len(ctxs) > 1 {
		parts = append(parts, fmt.Sprintf("the current context moves to %s", label(current)))
	}
	if len(already) > 0 {
		parts = append(parts, joinLabels(already, label)+isAre(already)+" already in the fleet")
	}
	if len(absent) > 0 {
		parts = append(parts, joinLabels(absent, label)+isAre(absent)+" not in the fleet")
	}
	ch.note = strings.Join(parts, ", ")

	return ch, nil
}

// nextMember returns the member listed after the context that left, wrapping
// around, among those that remain.
func nextMember(listed []string, left string, remaining []string) string {
	start := slices.Index(listed, left)
	for i := 1; i <= len(listed); i++ {
		if c := listed[(start+i)%len(listed)]; slices.Contains(remaining, c) {
			return c
		}
	}

	return remaining[0]
}

// labelIn is how a context is called in a selection: by its alias, if it has one.
func (*App) labelIn(sel config.FleetSelection, c string) string {
	if al := sel.Aliases[c]; al != "" {
		return al
	}

	return c
}

func isAre(cc []string) string {
	if len(cc) > 1 {
		return " are"
	}

	return " is"
}

func joinLabels(cc []string, label func(string) string) string {
	ll := make([]string, len(cc))
	for i, c := range cc {
		ll[i] = label(c)
	}

	return strings.Join(ll, ", ")
}

func appendOnce(ss []string, s string) []string {
	if slices.Contains(ss, s) {
		return ss
	}

	return append(ss, s)
}

// applyChange puts a planned change in effect: first the current context, if
// it moves, then the members.
func (a *App) applyChange(ch *fleetChange) error {
	sel := ch.sel
	if sel.Current != a.Config.ActiveContextName() {
		if err := a.moveCurrent(sel); err != nil {
			return err
		}
	}
	a.setFleetNote(ch.note)
	if len(ch.added) > 0 && sel.IsFleet() {
		a.flashLater(model.FlashInfo, "Dialing "+joinLabels(ch.added, func(c string) string { return a.labelIn(sel, c) })+"...")
	}
	a.reconcileFleet(sel)

	return nil
}

// moveCurrent makes a member the current context, as when the current one
// leaves the fleet. When the member is a connected session, its connection and
// factory become the app's own: nothing is dialed or rebuilt. Otherwise the app
// goes through a context switch.
func (a *App) moveCurrent(sel config.FleetSelection) error {
	var s *fleet.Session
	if a.fleet != nil {
		s, _ = a.fleet.Get(fleet.ClusterName(sel.Current))
	}
	if s == nil {
		return a.applyFleet(sel, cmd.NewInterpreter(""), false)
	}
	if s.Conn() == nil || s.Factory() == nil || s.Health() == fleet.Failed {
		return fmt.Errorf("can't move the current context to %q: it is unreachable%s", a.labelIn(sel, sel.Current), reasonOf(s))
	}
	if err := a.Config.Save(true); err != nil {
		slog.Error("Fail to save config to disk", slogs.Subsys, "config", slogs.Error, err)
	}

	oldConn, oldName := a.Conn(), a.Config.ActiveContextName()
	view, ns := a.Config.ActiveView(), a.Config.ActiveNamespace()

	a.Config.SetConnection(s.Conn())
	a.Config.Reset()
	if _, err := a.Config.ActivateContext(sel.Current); err != nil {
		a.Config.SetConnection(oldConn)
		a.Config.Reset()
		if _, e := a.Config.ActivateContext(oldName); e != nil {
			slog.Error("Unable to restore context", slogs.Context, oldName, slogs.Error, e)
		}

		return err
	}
	// The current context changes, what the user looks at does not.
	if err := a.Config.SetActiveNamespace(ns); err != nil {
		slog.Warn("Unable to keep the namespace", slogs.Namespace, ns, slogs.Error, err)
	}
	a.Config.SetActiveView(view)
	cur := a.Config.FleetSelection()
	cur.Current = sel.Current
	a.Config.SetFleetSelection(cur)

	a.setFactory(s.Factory())
	if a.clusterModel != nil {
		a.clusterModel.Rebind(a.factory)
	}
	if a.command != nil {
		a.command.rebind(a.factory)
		if err := a.command.Reset(a.Config.ContextAliasesPath(), true); err != nil {
			slog.Warn("Unable to reload the aliases", slogs.Error, err)
		}
	}
	a.ReloadStyles()
	a.refreshViews()
	a.refreshHeader()

	return nil
}

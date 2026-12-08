// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/k9s/internal/watch"
)

// setFleet makes the session's cluster set exactly sel.Contexts, with
// sel.Primary as primary. It is the one place that changes that set.
//
// The selection is validated first, with the rules of --contexts and --fleet:
// an invalid one is an error and nothing changes.
//
// With the same primary, the sessions that are no longer selected are removed
// (their dials in flight are canceled), the ones that stay are left alone,
// factories included, and the new ones are dialed in the background.
//
// With another primary, the app goes through the context switch for it, and a
// failed switch leaves everything as it was. Sessions of contexts in both the
// old and the new set survive the switch, the previous primary's included.
// The new primary is the exception: its session is built anew by the switch,
// so it is redialed if it already was a member.
func (a *App) setFleet(sel config.FleetSelection) error {
	return a.applyFleet(sel, cmd.NewInterpreter(""), false)
}

// applyFleet is setFleet, for a primary that may be rebuilt even if unchanged
// (force) and with the namespace of the command that asked for it.
func (a *App) applyFleet(sel config.FleetSelection, ci *cmd.Interpreter, force bool) error {
	known, err := a.contextNames()
	if err != nil {
		return err
	}
	if err := config.ValidateSelection(sel, known); err != nil {
		return err
	}
	if force || sel.Primary != a.Config.ActiveContextName() {
		return a.switchPrimary(ci, sel)
	}
	a.reconcileFleet(sel)

	return nil
}

// reconcileFleet applies a selection that keeps the primary.
func (a *App) reconcileFleet(sel config.FleetSelection) {
	cur := a.Config.FleetSelection()
	if sameSelection(cur, sel) {
		a.takeFleetNote()
		return
	}

	var primary *fleet.Session
	if a.fleet != nil {
		primary = a.fleet.Primary()
		for _, s := range a.fleet.Sessions() {
			if s != primary && !slices.Contains(sel.Contexts, s.Context()) {
				a.fleet.Remove(s.Name())
				a.forget(s.Name())
			}
		}
	}
	a.Config.SetFleetSelection(sel)
	a.applyMetricsSpecs()

	if a.fleet != nil && slices.ContainsFunc(sel.Contexts, func(c string) bool {
		_, ok := a.fleet.Get(fleet.ClusterName(c))
		return !ok
	}) {
		// Only the contexts that are not sessions yet get dialed. The summary
		// and the view restart come with the dial.
		a.fleetMx.Lock()
		a.dialed = false
		ctx := a.dialCtx
		a.fleetMx.Unlock()
		if ctx == nil {
			ctx = context.Background()
		}
		a.startFleet(ctx)
		a.refreshViews()
		a.refreshHeader()
		return
	}
	switch {
	case primary == nil:
	case sel.IsFleet():
		lvl, msg := a.fleetSummary(sel)
		a.flashLater(lvl, msg)
	default:
		if note := a.takeFleetNote(); note != "" {
			a.flashLater(model.FlashInfo, note+" | Using "+sel.Primary+" alone")
		}
	}
	a.refreshViews()
	a.refreshHeader()
}

func sameSelection(a, b config.FleetSelection) bool {
	return a.Name == b.Name &&
		a.Primary == b.Primary &&
		slices.Equal(a.Contexts, b.Contexts) &&
		maps.Equal(a.Aliases, b.Aliases) &&
		maps.Equal(a.Colors, b.Colors)
}

// refreshHeader has the header describe the fleet as it now is.
func (a *App) refreshHeader() {
	if a.clusterModel == nil || !a.IsRunning() {
		return
	}
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		a.clusterModel.Refresh()
	}()
}

// switchPrimary switches to the primary of the selection and makes the fleet
// hold the selected contexts.
func (a *App) switchPrimary(ci *cmd.Interpreter, sel config.FleetSelection) error {
	contextName := sel.Primary
	a.Halt()
	defer a.Resume()

	ct, err := a.swapConnectionTo(contextName, &sel)
	if err != nil {
		return err
	}
	if cns, ok := ci.NSArg(); ok {
		ct.Namespace.Active = cns
	}
	p := cmd.NewInterpreter(a.Config.ActiveView())
	p.ResetContextArg()
	if p.IsContextCmd() {
		a.Config.SetActiveView(client.PodGVR.String())
	}
	ns := a.Config.ActiveNamespace()
	_, nsExplicit := ci.NSArg()
	if !nsExplicit && !a.isValidNS(ns) {
		slog.Warn("Unable to validate namespace", slogs.Namespace, ns)
		if err := a.Config.SetActiveNamespace(ns); err != nil {
			return err
		}
	}
	a.Flash().Infof("Using %q namespace", ns)

	if err := a.Config.Save(true); err != nil {
		slog.Error("Fail to save config to disk", slogs.Subsys, "config", slogs.Error, err)
	}

	a.startPrimaryFactory(ns)

	if err := a.command.Reset(a.Config.ContextAliasesPath(), true); err != nil {
		return err
	}

	slog.Debug("Switching Context",
		slogs.Context, contextName,
		slogs.Namespace, ns,
		slogs.View, a.Config.ActiveView(),
	)
	if sel.IsFleet() {
		a.Flash().Infof("Switching to fleet %s, primary %q::%q", fleetLabel(sel), contextName, ns)
	} else {
		a.Flash().Infof("Switching context to %q::%q", contextName, ns)
	}
	a.ReloadStyles()
	a.gotoResource(a.Config.ActiveView(), "", true, true)
	if a.clusterModel != nil {
		go a.clusterModel.Reset(a.factory)
	}

	return nil
}

// startPrimaryFactory starts the new primary's factory. The sessions that
// survived the switch keep theirs running, and merely watch the namespace.
func (a *App) startPrimaryFactory(ns string) {
	for _, f := range a.factories() {
		if f == a.factory {
			f.Terminate()
			f.Start(ns)
			continue
		}
		if err := f.SetActiveNS(ns); err != nil {
			slog.Warn("Unable to set namespace on cluster",
				slogs.Context, f.Client().ActiveContext(), slogs.Namespace, ns, slogs.Error, err)
		}
	}
}

// kubeContexts returns the sorted names of the contexts of the kubeconfig.
func (a *App) kubeContexts() ([]string, error) {
	names, err := a.contextNames()
	if err != nil {
		return nil, err
	}
	slices.Sort(names)

	return names, nil
}

// selectionFor turns the value of a context argument into the selection to
// apply. It fails on an unknown fleet or context, and on a malformed value.
func (a *App) selectionFor(arg string) (config.FleetSelection, error) {
	s, err := cmd.ParseContextSelector(arg)
	if err != nil {
		return config.FleetSelection{}, err
	}

	return a.resolveSelector(&s)
}

// resolveSelector is planSelector for a selection about to be applied: what
// an @istio discovery found is told.
func (a *App) resolveSelector(s *cmd.ContextSelector) (config.FleetSelection, error) {
	sel, note, err := a.planSelector(s)
	if err != nil {
		return config.FleetSelection{}, err
	}
	a.announceMesh(sel, note)

	return sel, nil
}

// planSelector works out the selection of a selector and changes nothing. It
// returns what an @istio discovery found, to be told once applied.
func (a *App) planSelector(s *cmd.ContextSelector) (config.FleetSelection, string, error) {
	known, err := a.kubeContexts()
	if err != nil {
		return config.FleetSelection{}, "", err
	}
	cur := a.Config.FleetSelection()
	active := a.Config.ActiveContextName()

	var sel config.FleetSelection
	switch s.Kind {
	case cmd.SelectOne:
		n := s.Contexts[0]
		sel = config.FleetSelection{
			Contexts: []string{n},
			Primary:  n,
			Aliases:  keepKey(cur.Aliases, n),
			Colors:   keepKey(cur.Colors, n),
		}
	case cmd.SelectList:
		sel = config.FleetSelection{Contexts: s.Contexts}
	case cmd.SelectAll:
		sel = config.FleetSelection{Contexts: slices.Clone(known)}
		if i := slices.Index(sel.Contexts, active); i > 0 {
			sel.Contexts = slices.Concat([]string{active}, slices.Delete(sel.Contexts, i, i+1))
		}
	case cmd.SelectFleet:
		if sel, err = a.Config.NamedFleet(s.Fleet); err != nil {
			return config.FleetSelection{}, "", err
		}
	case cmd.SelectIstio:
		return a.istioSelection(known, active)
	case cmd.SelectAdjust, cmd.SelectPrimary:
		ch, err := a.planFor(s, known)
		if err != nil {
			return config.FleetSelection{}, "", err
		}
		sel = ch.sel
	default:
		return config.FleetSelection{}, "", errors.New("unsupported context selector")
	}
	if sel.Primary == "" {
		sel.Primary = config.PickPrimary(sel.Contexts, active)
	}
	if err := config.ValidateSelection(sel, known); err != nil {
		return config.FleetSelection{}, "", err
	}

	return sel, "", nil
}

// fleetNames returns the names of the fleets defined in the config.
func (a *App) fleetNames() []string {
	if a.Config == nil || a.Config.K9s == nil {
		return nil
	}

	return a.Config.FleetNames()
}

// replaceFleet makes the fleet follow a change of the primary connection.
//
// With no selection, it collapses to the single, new primary session. With
// one, the sessions of the other selected contexts survive as they are, the
// previous primary's included, which keeps its factory: only the new primary
// is built anew. Sessions and in-flight dials of contexts that are not
// selected are dropped. The previous factory is terminated exactly once, by
// its session.
func (a *App) replaceFleet(oldFactory *watch.Factory, conn client.Connection, name string, sel *config.FleetSelection) {
	a.fleetMx.Lock()
	if sel == nil {
		if a.dialCancel != nil {
			a.dialCancel()
		}
		a.dialCancel = nil
		a.seen = nil
	}
	a.dialed = false
	a.fleetMx.Unlock()

	owned := false
	if a.fleet != nil {
		for _, s := range a.fleet.Sessions() {
			owned = owned || (oldFactory != nil && s.Factory() == oldFactory)
			if sel != nil && s.Name() != fleet.ClusterName(name) && slices.Contains(sel.Contexts, s.Context()) {
				continue
			}
			a.fleet.Remove(s.Name())
			a.forget(s.Name())
		}
	}
	if !owned && oldFactory != nil {
		oldFactory.Terminate()
		dao.ReleaseMeta(oldFactory)
	}

	cur := a.Config.FleetSelection()
	if sel != nil {
		a.Config.SetFleetSelection(*sel)
	} else {
		a.Config.SetFleetSelection(config.FleetSelection{
			Contexts: []string{name},
			Primary:  name,
			Aliases:  keepKey(cur.Aliases, name),
			Colors:   keepKey(cur.Colors, name),
		})
	}
	a.applyMetricsSpecs()
	if a.fleet == nil {
		return
	}
	if _, err := a.fleet.Adopt(conn, a.factory); err != nil {
		slog.Error("Unable to adopt the new connection", slogs.Context, name, slogs.Error, err)
		return
	}
	if err := a.fleet.SetPrimary(fleet.ClusterName(name)); err != nil {
		slog.Error("Unable to set the primary cluster", slogs.Context, name, slogs.Error, err)
	}
	a.noteSeen(fleet.ClusterName(name), fleet.Ready)
}

// forget drops what is remembered of a cluster that left the fleet.
func (a *App) forget(n fleet.ClusterName) {
	a.fleetMx.Lock()
	defer a.fleetMx.Unlock()

	delete(a.seen, n)
	delete(a.faults, string(n))
}

// memberOf returns true if the context is one of the fleet's, when there is a fleet.
func (a *App) memberOf(ctx string) bool {
	if !a.multiCluster() {
		return false
	}

	return slices.Contains(a.Config.FleetSelection().Contexts, ctx)
}

// contextPlan is what the context argument of a command does, worked out with
// nothing changed.
type contextPlan struct {
	sel config.FleetSelection
	// change is the plan of an incremental selector, which is applied in place.
	change *fleetChange
	// meshNote is what an @istio discovery found.
	meshNote string
}

// planContextArg works out what a context argument does, and changes nothing.
func (a *App) planContextArg(arg string) (*contextPlan, error) {
	s, err := cmd.ParseContextSelector(arg)
	if err != nil {
		return nil, err
	}
	if s.Kind == cmd.SelectAdjust || s.Kind == cmd.SelectPrimary {
		known, e := a.kubeContexts()
		if e != nil {
			return nil, e
		}
		ch, e := a.planFor(&s, known)
		if e != nil {
			return nil, e
		}
		return &contextPlan{sel: ch.sel, change: ch}, nil
	}
	sel, note, err := a.planSelector(&s)
	if err != nil {
		return nil, err
	}

	return &contextPlan{sel: sel, meshNote: note}, nil
}

// namespaceAfter returns the namespace that is active once the plan is
// applied, without applying it: a member that is promoted keeps the one that
// is active, a context that is switched to brings its own.
func (a *App) namespaceAfter(pl *contextPlan) (string, error) {
	primary := pl.sel.Primary
	if primary == a.Config.ActiveContextName() {
		return a.Config.ActiveNamespace(), nil
	}
	if pl.change != nil && a.fleet != nil {
		if _, ok := a.fleet.Get(fleet.ClusterName(primary)); ok {
			return a.Config.ActiveNamespace(), nil
		}
	}

	return a.Config.K9s.ContextNamespace(primary)
}

// useContextArg applies the context argument of a command: one context, an
// ad-hoc fleet, every context or a named fleet. On error nothing changes.
func (a *App) useContextArg(p *cmd.Interpreter) error {
	arg, ok := p.HasContext()
	if !ok {
		return nil
	}
	pl, err := a.planContextArg(arg)
	if err != nil {
		return err
	}

	return a.applyContextPlan(pl, p)
}

// applyContextPlan puts a plan in effect, with the namespace of the command
// that asked for it.
func (a *App) applyContextPlan(pl *contextPlan, p *cmd.Interpreter) error {
	if pl.change != nil {
		return a.applyAdjust(pl.change)
	}
	sel := pl.sel
	a.announceMesh(sel, pl.meshNote)
	if sel.Primary != a.Config.ActiveContextName() {
		if err := a.Config.Save(true); err != nil {
			slog.Error("Config save failed during command exec", slogs.Error, err)
		} else {
			slog.Debug("Successfully saved config", slogs.Context, sel.Primary)
		}
	}
	if err := checkSwitchable(a, sel.Primary); err != nil {
		slog.Error("Unable to switch context", slogs.Error, err)
		return err
	}

	return a.applyFleet(sel, p, false)
}

// fleetRole tells what a context is to the fleet: the primary, a member or
// nothing, and the health of its session. It is blank unless the app works
// with several clusters.
func (a *App) fleetRole(name string) (role, health string) {
	if !a.multiCluster() {
		return "", ""
	}
	if !slices.Contains(a.Config.FleetSelection().Contexts, name) {
		return "", ""
	}
	role = "member"
	if name == a.Config.ActiveContextName() {
		role = "primary"
	}
	if a.fleet == nil {
		return role, fleet.Connecting.String()
	}
	if s, ok := a.fleet.Get(fleet.ClusterName(name)); ok {
		return role, s.Health().String()
	}
	if _, ok := a.fleet.Skipped()[name]; ok {
		return role, "skipped"
	}

	return role, fleet.Connecting.String()
}

// fleetView describes the fleet to the header: the primary first, then the
// other selected contexts, with the health the sessions already track. It is
// nil with a single cluster.
func (a *App) fleetView() *model.FleetView {
	if !a.multiCluster() || a.fleet == nil {
		return nil
	}
	sel := a.Config.FleetSelection()
	primary := a.Config.ActiveContextName()
	names := slices.Clone(sel.Contexts)
	if i := slices.Index(names, primary); i > 0 {
		names = slices.Concat([]string{primary}, slices.Delete(names, i, i+1))
	}

	v := &model.FleetView{Name: sel.Name, Members: make([]model.FleetRef, 0, len(names))}
	for _, n := range names {
		ref := model.FleetRef{
			Name:   n,
			Alias:  sel.Aliases[n],
			Color:  sel.Colors[n],
			Health: fleet.Connecting,
		}
		if s, ok := a.fleet.Get(fleet.ClusterName(n)); ok {
			ref.Health = s.Health()
			ref.Version = func(context.Context) (string, error) { return sessionVersion(s) }
			if conn := s.Conn(); conn != nil {
				ref.Metrics = func() client.MetricsStatus { return client.DialMetrics(conn).Status() }
			}
			if f := s.Factory(); f != nil && s.Conn() != nil && s.Conn().HasMetrics() {
				ref.Load = func(ctx context.Context) (client.ClusterMetrics, error) {
					var mx client.ClusterMetrics
					err := model.NewCluster(f).Metrics(ctx, &mx)

					return mx, err
				}
			}
		} else if _, ok := a.fleet.Skipped()[n]; ok {
			ref.Health = fleet.Failed
		}
		v.Members = append(v.Members, ref)
	}

	return v
}

func sessionVersion(s *fleet.Session) (string, error) {
	conn := s.Conn()
	if conn == nil {
		return "", errNoSession
	}
	info, err := conn.ServerVersion()
	if err != nil || info == nil {
		return "", err
	}

	return info.GitVersion, nil
}

// checkNotMember refuses to change a context the fleet relies on.
func (a *App) checkNotMember(name, what string) error {
	if !a.memberOf(name) {
		return nil
	}

	return fmt.Errorf("can't %s context %q: it is a member of the fleet. Leave the fleet first", what, name)
}

// fleetFromMarks builds the selection for the marked contexts. The primary is
// the one under the cursor if marked, else the current primary if marked, else
// the first marked one. Aliases and colors of the members stay.
func (a *App) fleetFromMarks(marked []string, cursor string) config.FleetSelection {
	primary := config.PickPrimary(marked, cursor, a.Config.ActiveContextName())
	ctxs := []string{primary}
	for _, m := range marked {
		if m != primary {
			ctxs = append(ctxs, m)
		}
	}
	cur := a.Config.FleetSelection()

	return config.FleetSelection{
		Contexts: ctxs,
		Primary:  primary,
		Aliases:  restrictKeys(cur.Aliases, ctxs),
		Colors:   restrictKeys(cur.Colors, ctxs),
	}
}

func restrictKeys(m map[string]string, keys []string) map[string]string {
	var out map[string]string
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if out == nil {
				out = make(map[string]string)
			}
			out[k] = v
		}
	}

	return out
}

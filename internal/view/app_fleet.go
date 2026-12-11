// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/watch"
)

const (
	// fleetCheckTimeout bounds how long a health check round waits on members.
	fleetCheckTimeout = 15 * time.Second
	maxErrLen         = 60
)

// fleetState holds the bookkeeping of the app's fleet.
type fleetState struct {
	fleet *fleet.Fleet

	fleetMx    sync.Mutex
	dialed     bool
	dialCancel context.CancelFunc
	dialDone   chan struct{}
	seen       map[fleet.ClusterName]fleet.Health
	checking   map[fleet.ClusterName]bool
	// faults remembers the clusters a merged table reported bad, so each is flashed once.
	faults map[string]model.ClusterState
	wg     sync.WaitGroup

	// flashFn shows a message through the UI event loop. Tests replace it.
	flashFn func(model.FlashLevel, string)
	// checkTimeout overrides fleetCheckTimeout.
	checkTimeout time.Duration
	// dialCtx is the context the background dials follow. It is the one
	// given to startFleet.
	dialCtx context.Context
	// dialer overrides how the fleet connects to its members. Tests set it.
	dialer fleet.Dialer
	// restartFn, if set, is told each time the views are asked to restart.
	restartFn func()
	// mesh holds what the Istio features keep.
	mesh meshState
	// confirmFn asks the user to agree to a change. Tests replace it.
	confirmFn func(title, msg string, ok func())
	// fleetNote says what a fleet adjustment did, to head the next summary.
	fleetNote string
	// metricsSeen is the state each cluster's metrics source was last seen in.
	metricsSeen metricsSeen
	metricsMx   sync.Mutex
	// groupPick says whether this session shows a row per object, once the user
	// chose: until then the config does.
	groupPick groupChoice
}

// Fleet returns the clusters the app is connected to.
func (a *App) Fleet() *fleet.Fleet {
	return a.fleet
}

// initFleet creates the fleet and adopts the initial connection and factory
// as a regular ephemeral member. A connection that is not usable yet is not
// adopted in single-cluster mode: the fleet stays empty, as k9s can run without
// a reachable cluster.
func (a *App) initFleet() {
	conn := a.Conn()
	a.fleet = fleet.New(conn.Config(), fleet.Options{
		Dialer:     a.dialer,
		ProxyFor:   a.Config.K9s.ContextProxy,
		MetricsFor: a.metricsSpecFor,
		FailAfter:  int(a.Config.K9s.MaxConnRetry),
		OnReady:    a.activateSession,
	})
	if !conn.ConnectionOK() && !a.multiCluster() {
		slog.Warn("Initial connection is not ready. Starting with an empty fleet")
		return
	}
	s, err := a.fleet.Adopt(conn, a.factory)
	if err != nil {
		slog.Error("Unable to adopt initial connection", slogs.Error, err)
		return
	}
	a.noteSeen(s.Name(), s.Health())
}

// multiCluster returns true if the app was asked to work with several clusters,
// whether or not they are all connected yet.
func (a *App) multiCluster() bool {
	return a.Config.FleetSelection().IsFleet() || a.isFleet()
}

// isValidNS checks a namespace exists. With a fleet, a namespace need not
// exist everywhere: one ready cluster knowing it is enough.
func (a *App) isValidNS(ns string) bool {
	if !a.isFleet() {
		return a.Conn().IsValidNamespace(ns)
	}
	for _, s := range a.fleet.Ready() {
		if c := s.Conn(); c != nil && c.IsValidNamespace(ns) {
			return true
		}
	}

	return false
}

func (a *App) defaultSession() *fleet.Session {
	if a.fleet == nil {
		return nil
	}

	return a.fleet.DefaultSession()
}

// currentSession returns the session of the current context: the kubeconfig
// context the app was started on or last switched to. It is nil if there is no
// fleet or the current context is not a member. It never stands in another
// cluster, whatever the health of the current one.
func (a *App) currentSession() *fleet.Session {
	if a.fleet == nil {
		return nil
	}
	name := a.Config.ActiveContextName()
	if name == "" {
		if c := a.Conn(); c != nil {
			name = c.ActiveContext()
		}
	}
	if name == "" {
		return nil
	}
	s, _ := a.fleet.Get(fleet.ClusterName(name))

	return s
}

// factories returns the factory of every connected session, plus the app's own
// if it is not part of the fleet.
func (a *App) factories() []*watch.Factory {
	var ff []*watch.Factory
	if a.fleet != nil {
		for _, s := range a.fleet.Sessions() {
			if f := s.Factory(); f != nil {
				ff = append(ff, f)
			}
		}
	}
	if a.factory != nil && !slices.Contains(ff, a.factory) {
		ff = append(ff, a.factory)
	}

	return ff
}

// setActiveNS applies a namespace to every factory. Only a failure on the
// app's own factory is reported: others merely get logged.
func (a *App) setActiveNS(ns string) error {
	var err error
	for _, f := range a.factories() {
		e := f.SetActiveNS(ns)
		switch {
		case e == nil:
		case f == a.factory:
			err = e
		default:
			slog.Warn("Unable to set namespace on cluster",
				slogs.Context, f.Client().ActiveContext(), slogs.Namespace, ns, slogs.Error, e)
		}
	}

	return err
}

// activateSession starts a connected session's factory for the active
// namespace and loads its resource metadata.
func (a *App) activateSession(s *fleet.Session) {
	if s.Activate(a.Config.ActiveNamespace()) {
		a.noteSeen(s.Name(), fleet.Ready)
	}
}

// startFleet dials the other members of a fleet in the background, once, until
// ctx is done.
func (a *App) startFleet(ctx context.Context) {
	if a.fleet == nil {
		return
	}
	a.fleetMx.Lock()
	a.dialCtx = ctx
	if !a.Config.FleetSelection().IsFleet() || a.dialed {
		a.fleetMx.Unlock()
		return
	}
	a.dialed = true
	dctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	prev := a.dialCancel
	a.dialCancel = func() {
		if prev != nil {
			prev()
		}
		cancel()
	}
	a.dialDone = done
	a.wg.Add(1)
	a.fleetMx.Unlock()

	go func() {
		defer a.wg.Done()
		defer close(done)
		defer cancel()
		if err := a.dialFleet(dctx); err != nil && ctx.Err() != nil {
			// Interrupted: let the next Resume try again.
			a.fleetMx.Lock()
			a.dialed = false
			a.fleetMx.Unlock()
		}
	}()
}

// refreshWhenDialed refreshes the header once the members are dialed: the
// first refresh of the cluster updater runs before there are any, and the next
// one is a whole refresh period away.
func (a *App) refreshWhenDialed(ctx context.Context) {
	a.fleetMx.Lock()
	done := a.dialDone
	a.fleetMx.Unlock()
	if done == nil || a.clusterModel == nil {
		return
	}
	select {
	case <-done:
		a.clusterModel.Refresh()
	case <-ctx.Done():
	}
}

// dialFleet connects all members in the selection (already-registered contexts
// are skipped by Fleet.Dial) and flashes a summary. It returns an error only if
// ctx ended before dialing completed.
func (a *App) dialFleet(ctx context.Context) error {
	sel := a.Config.FleetSelection()

	err := a.fleet.Dial(ctx, sel.Contexts...)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	for _, s := range a.fleet.Sessions() {
		a.noteSeen(s.Name(), s.Health())
	}
	if err != nil {
		a.flash(model.FlashWarn, fmt.Sprintf("Fleet %s: %v", fleetLabel(sel), err))
		return nil
	}
	// Restart first: the summary must be what stays on screen afterwards.
	a.restartTop()
	lvl, msg := a.fleetSummary(sel)
	a.flash(lvl, msg)

	return nil
}

// restartTop makes the view on top pick up the fleet that was just dialed: its
// model context is built when it starts.
func (a *App) restartTop() {
	if !a.isFleet() {
		return
	}
	a.refreshViews()
}

// refreshViews restarts the view on top, whose merged tables then add or drop
// the clusters of the fleet.
func (a *App) refreshViews() {
	if a.restartFn != nil {
		a.restartFn()
	}
	if a.flashFn != nil || !a.IsRunning() {
		return
	}
	a.QueueUpdateDraw(a.restartTopView)
}

// restartTopView restarts the view on top, once its marks are forgotten: they
// were made on the rows of a fleet that is not the one the view restarts with.
func (a *App) restartTopView() {
	top := a.Content.Top()
	if top == nil {
		return
	}
	if m, ok := top.(interface{ ClearMarks() }); ok {
		m.ClearMarks()
	}
	// The summary of the fleet is already on its way to the flash: don't cover it.
	if q, ok := top.(interface{ quietNextView() }); ok {
		q.quietNextView()
	}
	top.Stop()
	top.Start()
}

// flashLater shows a message without ever blocking the caller on the UI loop.
func (a *App) flashLater(l model.FlashLevel, msg string) {
	if a.flashFn != nil {
		a.flashFn(l, msg)
		return
	}
	go a.QueueUpdateDraw(func() {
		a.Flash().SetMessage(l, msg)
	})
}

func (a *App) setFleetNote(note string) {
	a.fleetMx.Lock()
	a.fleetNote = note
	a.fleetMx.Unlock()
}

// takeFleetNote returns what the last adjustment of the fleet did, once.
func (a *App) takeFleetNote() string {
	a.fleetMx.Lock()
	defer a.fleetMx.Unlock()

	note := a.fleetNote
	a.fleetNote = ""

	return note
}

func fleetLabel(sel config.FleetSelection) string {
	if sel.Name == "" {
		return "ad-hoc"
	}

	return sel.Name
}

func (a *App) plainFleetSummary(sel config.FleetSelection) (lvl model.FlashLevel, msg string) {
	total, ready := len(sel.Contexts), len(a.fleet.Ready())
	msg = fmt.Sprintf("Fleet %s: %d/%d clusters ready", fleetLabel(sel), ready, total)
	if note := a.takeFleetNote(); note != "" {
		msg = note + " | " + msg
	}
	if ready >= total {
		return model.FlashInfo, msg
	}

	var bad []string
	for _, s := range a.fleet.Sessions() {
		if s.Health() == fleet.Ready {
			continue
		}
		reason := "unreachable"
		if err := s.Err(); err != nil {
			reason = shorten(err.Error())
		}
		bad = append(bad, fmt.Sprintf("%s (%s)", a.clusterLabel(string(s.Name())), reason))
	}
	skipped := a.fleet.Skipped()
	for _, n := range slices.Sorted(maps.Keys(skipped)) {
		if !slices.Contains(sel.Contexts, n) {
			continue
		}
		bad = append(bad, fmt.Sprintf("%s (%s)", n, shorten(skipped[n])))
	}

	return model.FlashWarn, msg + ": " + strings.Join(bad, ", ")
}

func shorten(s string) string {
	s, _, _ = strings.Cut(s, "\n")
	if len(s) > maxErrLen {
		s = s[:maxErrLen] + "..."
	}

	return s
}

// flash shows a message through the UI event loop.
func (a *App) flash(l model.FlashLevel, msg string) {
	if a.flashFn != nil {
		a.flashFn(l, msg)
		return
	}
	a.QueueUpdateDraw(func() {
		a.Flash().SetMessage(l, msg)
	})
}

func (a *App) noteSeen(n fleet.ClusterName, h fleet.Health) fleet.Health {
	a.fleetMx.Lock()
	defer a.fleetMx.Unlock()

	if a.seen == nil {
		a.seen = make(map[fleet.ClusterName]fleet.Health)
	}
	prev := a.seen[n]
	a.seen[n] = h

	return prev
}

func (a *App) beginCheck(n fleet.ClusterName) bool {
	a.fleetMx.Lock()
	defer a.fleetMx.Unlock()

	if a.checking[n] {
		return false
	}
	if a.checking == nil {
		a.checking = make(map[fleet.ClusterName]bool)
	}
	a.checking[n] = true

	return true
}

func (a *App) endCheck(n fleet.ClusterName) {
	a.fleetMx.Lock()
	delete(a.checking, n)
	a.fleetMx.Unlock()
}

// goCheckFleet checks the fleet sessions (except exclude, if non-nil) in the background.
func (a *App) goCheckFleet(ctx context.Context, exclude *fleet.Session) {
	if a.fleet == nil || len(a.fleet.Sessions()) == 0 {
		return
	}
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		a.checkFleetExcept(ctx, exclude)
	}()
}

// checkFleet health checks every session in the fleet concurrently.
func (a *App) checkFleet(ctx context.Context) {
	a.checkFleetExcept(ctx, nil)
}

// checkFleetExcept health checks every session (except exclude, if non-nil)
// concurrently, and waits for them for a bounded time. A member that is slow
// keeps being checked on its own, and is skipped by later rounds until it answers.
func (a *App) checkFleetExcept(ctx context.Context, exclude *fleet.Session) {
	if a.fleet == nil {
		return
	}
	var round sync.WaitGroup
	for _, s := range a.fleet.Sessions() {
		if s == exclude || !a.beginCheck(s.Name()) {
			continue
		}
		round.Add(1)
		a.wg.Add(1)
		go func() {
			defer a.wg.Done()
			defer round.Done()
			defer a.endCheck(s.Name())
			a.checkSession(ctx, s)
		}()
	}

	done := make(chan struct{})
	a.wg.Add(1)
	go func() {
		defer a.wg.Done()
		round.Wait()
		close(done)
	}()
	timeout := cmpDuration(a.checkTimeout, fleetCheckTimeout)
	select {
	case <-done:
	case <-ctx.Done():
	case <-time.After(timeout):
		slog.Warn("Fleet health check timed out", slogs.Duration, timeout)
	}
}

func cmpDuration(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}

	return def
}

func (a *App) checkSession(ctx context.Context, s *fleet.Session) {
	if s.Conn() == nil {
		// Never reached, or lost: dial again, on the check cadence.
		if s.Health() != fleet.Failed {
			return
		}
		if err := a.fleet.Redial(ctx, s.Name()); err != nil {
			slog.Debug("Redial failed", slogs.Context, s.Context(), slogs.Error, err)
			return
		}
		a.noteSeen(s.Name(), fleet.Ready)
		a.flash(model.FlashInfo, fmt.Sprintf("Cluster %s is back", a.clusterLabel(string(s.Name()))))
		a.listAgain()
		return
	}

	st := s.Check()
	prev := a.noteSeen(s.Name(), st)
	switch {
	case prev == fleet.Ready && (st == fleet.Degraded || st == fleet.Failed):
		a.flash(model.FlashWarn, fmt.Sprintf("Cluster %s is unreachable", a.clusterLabel(string(s.Name()))))
	case (prev == fleet.Degraded || prev == fleet.Failed) && st == fleet.Ready:
		a.flash(model.FlashInfo, fmt.Sprintf("Cluster %s is back", a.clusterLabel(string(s.Name()))))
		a.listAgain()
	}
}

// listAgain has the table on top list again. A cluster that is back is counted
// ready at once, and would otherwise show its rows at the table's next tick.
// It is called from health check goroutines, so while the UI runs the restart is
// queued on the UI goroutine.
func (a *App) listAgain() {
	restart := func() {
		top := a.Content.Top()
		if _, ok := top.(TableViewer); !ok {
			return
		}
		top.Stop()
		top.Start()
	}
	if !a.IsRunning() {
		restart()
		return
	}
	a.QueueUpdateDraw(restart)
}

func keepKey(m map[string]string, k string) map[string]string {
	if v, ok := m[k]; ok {
		return map[string]string{k: v}
	}

	return nil
}

// closeFleet stops dialing and closes every session.
func (a *App) closeFleet() {
	a.fleetMx.Lock()
	if a.dialCancel != nil {
		a.dialCancel()
	}
	a.fleetMx.Unlock()
	if a.fleet != nil {
		a.fleet.Close()
	}
}

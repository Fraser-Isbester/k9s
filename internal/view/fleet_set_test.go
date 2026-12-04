// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func init() {
	// Switching context loads the aliases, and generates their file in the
	// config dir: keep it out of the source tree.
	if config.AppConfigDir == "" {
		config.AppConfigDir = filepath.Join(os.TempDir(), "k9s-view-test-config")
	}
}

// sel builds a selection whose primary is the first context.
func sel(ctxs ...string) config.FleetSelection {
	return config.FleetSelection{Contexts: ctxs, Primary: ctxs[0]}
}

// snapshot remembers the sessions of a fleet, their factories and a forwarder on each.
type snapshot struct {
	sessions  map[fleet.ClusterName]*fleet.Session
	factories map[fleet.ClusterName]*watch.Factory
	pfs       map[fleet.ClusterName]*countingForwarder
}

func takeSnapshot(a *App) snapshot {
	sn := snapshot{
		sessions:  make(map[fleet.ClusterName]*fleet.Session),
		factories: make(map[fleet.ClusterName]*watch.Factory),
		pfs:       make(map[fleet.ClusterName]*countingForwarder),
	}
	for _, s := range a.Fleet().Sessions() {
		sn.sessions[s.Name()] = s
		sn.factories[s.Name()] = s.Factory()
		sn.pfs[s.Name()] = &countingForwarder{id: "default/p|c|80:80"}
		s.Factory().AddForwarder(sn.pfs[s.Name()])
	}

	return sn
}

func names(a *App) []string {
	var nn []string
	for _, s := range a.Fleet().Sessions() {
		nn = append(nn, string(s.Name()))
	}

	return nn
}

// waitReady waits for the dials of the fleet to land.
func waitReady(t *testing.T, a *App, n int) {
	t.Helper()

	eventually(t, "members to be ready", func() bool { return len(a.Fleet().Ready()) == n })
}

// runApp makes the app resumable in a test: what it starts is stopped at the end.
// It returns what the flash model was told.
func runApp(t *testing.T, e *fleetEnv) func() []model.LevelMessage {
	t.Helper()

	t.Cleanup(func() {
		// What Resume started must be over before the fleet is closed.
		e.app.Halt()
		done := make(chan struct{})
		go func() { e.app.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("the app's goroutines are still running")
		}
	})

	return captureFlash(t, e.app)
}

func TestSetFleetAddsMembers(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	a := e.app
	var restarts atomic.Int32
	a.restartFn = func() { restarts.Add(1) }
	sn := takeSnapshot(a)

	require.NoError(t, a.setFleet(sel("alpha", "beta")))
	waitReady(t, a, 2)

	assert.Equal(t, []string{"alpha", "beta"}, names(a))
	assert.Same(t, sn.sessions["alpha"], a.Fleet().Primary(), "the primary is left alone")
	assert.Same(t, sn.factories["alpha"], a.Fleet().Primary().Factory())
	assert.Same(t, a.factory, a.Fleet().Primary().Factory())
	assert.Equal(t, []string{"alpha", "beta"}, a.Config.FleetSelection().Contexts)
	assert.True(t, a.isFleet())
	assert.Positive(t, restarts.Load(), "views pick up the new member")
	beta, _ := a.Fleet().Get("beta")
	assert.Equal(t, []string{"pod-beta"}, podsOf(t, beta.Factory(), "default"))

	// Adding another leaves the members as they are: same sessions, same factories.
	sn = takeSnapshot(a)
	require.NoError(t, a.setFleet(sel("alpha", "beta", "gamma")))
	waitReady(t, a, 3)

	assert.Equal(t, []string{"alpha", "beta", "gamma"}, names(a))
	for _, n := range []fleet.ClusterName{"alpha", "beta"} {
		s, _ := a.Fleet().Get(n)
		assert.Same(t, sn.sessions[n], s, n)
		assert.Same(t, sn.factories[n], s.Factory(), n)
		assert.Zero(t, sn.pfs[n].stops.Load(), "%s is not restarted", n)
	}
	eventually(t, "summaries", func() bool { return len(e.flashes.matching("clusters ready")) == 2 })
}

func TestSetFleetRemovesMembers(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	a := e.app
	var restarts atomic.Int32
	a.restartFn = func() { restarts.Add(1) }
	sn := takeSnapshot(a)

	require.NoError(t, a.setFleet(sel("alpha", "gamma")))

	assert.Equal(t, []string{"alpha", "gamma"}, names(a))
	assert.Equal(t, int32(1), sn.pfs["beta"].stops.Load(), "the removed member is terminated once")
	assert.Nil(t, sn.sessions["beta"].Factory())
	for _, n := range []fleet.ClusterName{"alpha", "gamma"} {
		s, _ := a.Fleet().Get(n)
		assert.Same(t, sn.sessions[n], s, n)
		assert.Same(t, sn.factories[n], s.Factory(), n)
		assert.Zero(t, sn.pfs[n].stops.Load(), "%s is untouched", n)
	}
	assert.Equal(t, []string{"alpha", "gamma"}, a.Config.FleetSelection().Contexts)
	assert.Positive(t, restarts.Load())
	assert.Len(t, e.flashes.matching("2/2 clusters ready"), 1)

	// Decorations of members that left are gone with them.
	s := sel("alpha", "gamma")
	s.Aliases = map[string]string{"alpha": "a"}
	require.NoError(t, a.setFleet(s))
	assert.Equal(t, map[string]string{"alpha": "a"}, a.Config.FleetSelection().Aliases)
	assert.Zero(t, sn.pfs["alpha"].stops.Load())
}

func TestSetFleetSingleFleetSingle(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	a := e.app
	sn := takeSnapshot(a)

	// Setting what is already there changes nothing.
	require.NoError(t, a.setFleet(sel("alpha")))
	assert.Same(t, sn.sessions["alpha"], a.Fleet().Primary())

	require.NoError(t, a.setFleet(sel("alpha", "beta", "gamma")))
	waitReady(t, a, 3)
	beta, _ := a.Fleet().Get("beta")
	gamma, _ := a.Fleet().Get("gamma")
	bf, gf := beta.Factory(), gamma.Factory()
	bpf, gpf := &countingForwarder{id: "default/p|c|80:80"}, &countingForwarder{id: "default/p|c|80:80"}
	bf.AddForwarder(bpf)
	gf.AddForwarder(gpf)

	require.NoError(t, a.setFleet(sel("alpha")))

	assert.Equal(t, []string{"alpha"}, names(a))
	assert.Same(t, sn.sessions["alpha"], a.Fleet().Primary())
	assert.Same(t, sn.factories["alpha"], a.factory)
	assert.Zero(t, sn.pfs["alpha"].stops.Load())
	assert.Equal(t, int32(1), bpf.stops.Load())
	assert.Equal(t, int32(1), gpf.stops.Load())
	assert.False(t, a.Config.FleetSelection().IsFleet())
	assert.False(t, a.isFleet())
	assert.Equal(t, fleet.Ready, a.primarySession().Health())
}

func TestSetFleetInvalidChangesNothing(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	a := e.app
	sn := takeSnapshot(a)
	before := a.Config.FleetSelection()

	uu := map[string]struct {
		sel config.FleetSelection
		err string
	}{
		"empty":     {sel: config.FleetSelection{}, err: "no context"},
		"unknown":   {sel: sel("alpha", "nope"), err: "not found in kubeconfig"},
		"duplicate": {sel: config.FleetSelection{Contexts: []string{"alpha", "beta", "alpha"}, Primary: "alpha"}, err: "duplicate"},
		"primary":   {sel: config.FleetSelection{Contexts: []string{"alpha", "beta"}, Primary: "gamma"}, err: "not a member"},
		"alias_key": {
			sel: config.FleetSelection{Contexts: []string{"alpha"}, Primary: "alpha", Aliases: map[string]string{"beta": "b"}},
			err: "not a context of the fleet",
		},
		"alias_collision": {
			sel: config.FleetSelection{
				Contexts: []string{"alpha", "beta"}, Primary: "alpha",
				Aliases: map[string]string{"alpha": "beta"},
			},
			err: "collides",
		},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			require.ErrorContains(t, a.setFleet(u.sel), u.err)

			assert.Equal(t, []string{"alpha", "beta", "gamma"}, names(a))
			for n, s := range sn.sessions {
				got, _ := a.Fleet().Get(n)
				assert.Same(t, s, got)
				assert.Same(t, sn.factories[n], got.Factory())
				assert.Zero(t, sn.pfs[n].stops.Load())
			}
			assert.Equal(t, before, a.Config.FleetSelection())
			assert.Equal(t, "alpha", a.Config.ActiveContextName())
		})
	}
}

func TestSetFleetChangePrimary(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	runApp(t, e)
	a := e.app
	sn := takeSnapshot(a)

	require.NoError(t, a.setFleet(sel("beta", "alpha")))
	waitReady(t, a, 2)

	assert.Equal(t, "beta", a.Config.ActiveContextName())
	assert.Equal(t, "beta", a.Conn().ActiveContext())
	assert.Equal(t, fleet.ClusterName("beta"), a.Fleet().Primary().Name())
	assert.Same(t, a.factory, a.Fleet().Primary().Factory())
	assert.True(t, a.Fleet().Primary().Conn().ConnectionOK())
	assert.Equal(t, []string{"pod-beta"}, podsOf(t, a.factory, "default"))
	assert.Equal(t, []string{"beta", "alpha"}, a.Config.FleetSelection().Contexts)
	assert.Equal(t, "beta", a.Config.FleetSelection().Primary)

	// A member in both sets survives, the previous primary included, as is.
	alpha, ok := a.Fleet().Get("alpha")
	require.True(t, ok)
	assert.Same(t, sn.sessions["alpha"], alpha)
	assert.Same(t, sn.factories["alpha"], alpha.Factory())
	assert.Zero(t, sn.pfs["alpha"].stops.Load())

	// The new primary is built anew, and what is not selected is gone.
	beta, _ := a.Fleet().Get("beta")
	assert.NotSame(t, sn.sessions["beta"], beta)
	assert.NotSame(t, sn.factories["beta"], beta.Factory())
	assert.Equal(t, int32(1), sn.pfs["beta"].stops.Load())
	assert.Equal(t, int32(1), sn.pfs["gamma"].stops.Load())
	_, ok = a.Fleet().Get("gamma")
	assert.False(t, ok)

	// Down to a single context is the plain context switch.
	require.NoError(t, a.setFleet(sel("gamma")))
	assert.Equal(t, []string{"gamma"}, names(a))
	assert.Equal(t, "gamma", a.Config.ActiveContextName())
	assert.Equal(t, int32(1), sn.pfs["alpha"].stops.Load())
	assert.False(t, a.isFleet())
}

func TestSetFleetFailedPrimaryChangeKeepsSet(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	runApp(t, e)
	a := e.app
	sn := takeSnapshot(a)
	before := a.Config.FleetSelection()

	e.clusters["gamma"].SetReachable(false)
	require.Error(t, a.setFleet(sel("gamma", "alpha")))

	assert.Equal(t, []string{"alpha", "beta", "gamma"}, names(a))
	for n, s := range sn.sessions {
		got, _ := a.Fleet().Get(n)
		assert.Same(t, s, got)
		assert.Same(t, sn.factories[n], got.Factory())
		assert.Zero(t, sn.pfs[n].stops.Load(), n)
	}
	assert.Equal(t, before, a.Config.FleetSelection())
	assert.Equal(t, "alpha", a.Config.ActiveContextName())
	assert.Same(t, sn.sessions["alpha"], a.Fleet().Primary())
}

// blockingDialer dials every context as usual but the blocked one, which waits
// for its context to end.
type blockingDialer struct {
	block    string
	entered  chan struct{}
	canceled chan struct{}
}

func (d *blockingDialer) dial(ctx context.Context, cfg *client.Config) (client.Connection, error) {
	name, err := cfg.CurrentContextName()
	if err != nil {
		return nil, err
	}
	if name == d.block {
		close(d.entered)
		<-ctx.Done()
		close(d.canceled)

		return nil, ctx.Err()
	}

	return client.NewConnection(cfg, slog.Default())
}

func TestSetFleetCancelsDialsOfRemovedMembers(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	a := e.app
	d := &blockingDialer{block: "gamma", entered: make(chan struct{}), canceled: make(chan struct{})}
	a.dialer = d.dial
	a.initFleet()

	require.NoError(t, a.setFleet(sel("alpha", "beta", "gamma")))
	select {
	case <-d.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("gamma was never dialed")
	}
	waitReady(t, a, 2)
	gamma, ok := a.Fleet().Get("gamma")
	require.True(t, ok)
	assert.Equal(t, fleet.Connecting, gamma.Health())

	require.NoError(t, a.setFleet(sel("alpha", "beta")))

	select {
	case <-d.canceled:
	case <-time.After(10 * time.Second):
		t.Fatal("the dial of the removed member was not canceled")
	}
	assert.Equal(t, []string{"alpha", "beta"}, names(a))
	assert.Nil(t, gamma.Conn())
	beta, _ := a.Fleet().Get("beta")
	assert.Equal(t, fleet.Ready, beta.Health(), "members that stay are not disturbed")

	// The dial goroutine ends once it is canceled.
	done := make(chan struct{})
	go func() { a.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("dial goroutine still running")
	}
}

func TestSwitchContextIsASingleSelection(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	runApp(t, e)
	a := e.app

	// Collapsing onto the primary needs no switch.
	require.NoError(t, a.switchContext(cmd.NewInterpreter("pods @alpha"), false))
	assert.Equal(t, []string{"alpha"}, names(a))
	assert.Equal(t, []string{"alpha"}, a.Config.FleetSelection().Contexts)
	assert.False(t, a.isFleet())

	require.NoError(t, a.switchContext(cmd.NewInterpreter("pods @beta"), false))
	assert.Equal(t, []string{"beta"}, names(a))
	assert.Equal(t, "beta", a.Config.ActiveContextName())

	require.Error(t, a.switchContext(cmd.NewInterpreter("pods @nope"), false))
	assert.Equal(t, "beta", a.Config.ActiveContextName())
}

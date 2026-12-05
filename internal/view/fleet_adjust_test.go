// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// adjust applies a selector the way a command does.
func adjust(t *testing.T, a *App, arg string) error {
	t.Helper()

	s, err := cmd.ParseContextSelector(arg)
	require.NoError(t, err)

	return a.adjustFleet(&s)
}

// requests counts what the cluster was asked so far.
func requests(e *fleetEnv, name string) int {
	return len(e.clusters[name].Requests())
}

// flashed returns the texts flashed so far, whichever way they were.
func flashedTexts(e *fleetEnv, direct func() []model.LevelMessage) []string {
	var out []string
	for _, f := range e.flashes.matching("") {
		out = append(out, f.text)
	}
	for _, m := range direct() {
		out = append(out, m.Text)
	}

	return out
}

func hasFlash(e *fleetEnv, direct func() []model.LevelMessage, sub string) bool {
	for _, tx := range flashedTexts(e, direct) {
		if strings.Contains(tx, sub) {
			return true
		}
	}

	return false
}

func TestAdjustAddDialsOnlyTheNewMember(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	direct := captureFlash(t, e.app)
	a := e.app
	var restarts atomic.Int32
	a.restartFn = func() { restarts.Add(1) }
	sn := takeSnapshot(a)
	alpha := requests(e, "alpha")

	require.NoError(t, adjust(t, a, "+beta"))
	waitReady(t, a, 2)
	eventually(t, "the summary", func() bool { return hasFlash(e, direct, "Added beta | Fleet ad-hoc: 2/2 clusters ready") })

	assert.Equal(t, []string{"alpha", "beta"}, names(a))
	assert.Equal(t, []string{"alpha", "beta"}, a.Config.FleetSelection().Contexts)
	assert.Equal(t, "alpha", a.Config.FleetSelection().Primary)
	assert.True(t, a.isFleet())
	assert.Same(t, sn.sessions["alpha"], a.Fleet().Primary())
	assert.Same(t, sn.factories["alpha"], a.Fleet().Primary().Factory())
	assert.Same(t, a.factory, sn.factories["alpha"])
	assert.Zero(t, sn.pfs["alpha"].stops.Load())
	assert.Equal(t, alpha, requests(e, "alpha"), "the primary is not asked anything more")
	assert.Zero(t, requests(e, "gamma"), "gamma is not part of it")
	assert.Positive(t, requests(e, "beta"))
	assert.Positive(t, restarts.Load(), "the views pick up the member")
	assert.True(t, hasFlash(e, direct, "Dialing beta..."))

	// Adding another keeps both of them as they are.
	sn = takeSnapshot(a)
	alpha, beta := requests(e, "alpha"), requests(e, "beta")
	require.NoError(t, adjust(t, a, "+gamma"))
	waitReady(t, a, 3)

	assert.Equal(t, []string{"alpha", "beta", "gamma"}, names(a))
	for _, n := range []fleet.ClusterName{"alpha", "beta"} {
		s, _ := a.Fleet().Get(n)
		assert.Same(t, sn.sessions[n], s, n)
		assert.Same(t, sn.factories[n], s.Factory(), n)
		assert.Zero(t, sn.pfs[n].stops.Load(), n)
	}
	assert.Equal(t, alpha, requests(e, "alpha"))
	assert.Equal(t, beta, requests(e, "beta"))
}

func TestAdjustAddingAMemberIsANoOp(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	direct := captureFlash(t, e.app)
	a := e.app
	a.Config.SetFleetSelection(config.FleetSelection{
		Name: "prod", Contexts: []string{"alpha", "beta"}, Primary: "alpha",
		Aliases: map[string]string{"beta": "b"},
	})
	before, sn := a.Config.FleetSelection(), takeSnapshot(a)
	n := requests(e, "alpha") + requests(e, "beta")

	require.NoError(t, adjust(t, a, "+beta"))
	require.NoError(t, adjust(t, a, "+b"))
	require.NoError(t, adjust(t, a, "-gamma"))

	assert.Equal(t, before, a.Config.FleetSelection(), "even the name of the fleet stays")
	assert.Equal(t, n, requests(e, "alpha")+requests(e, "beta"))
	for name, s := range sn.sessions {
		got, ok := a.Fleet().Get(name)
		require.True(t, ok)
		assert.Same(t, s, got)
	}
	eventually(t, "the reports", func() bool {
		return hasFlash(e, direct, "b is already in the fleet") && hasFlash(e, direct, "gamma is not in the fleet")
	})
}

func TestAdjustRemoveClosesOnlyThatSession(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	direct := captureFlash(t, e.app)
	a := e.app
	sn := takeSnapshot(a)
	alpha, beta := requests(e, "alpha"), requests(e, "beta")

	require.NoError(t, adjust(t, a, "-gamma"))

	assert.Equal(t, []string{"alpha", "beta"}, names(a))
	assert.Equal(t, []string{"alpha", "beta"}, a.Config.FleetSelection().Contexts)
	assert.Equal(t, int32(1), sn.pfs["gamma"].stops.Load(), "gamma's factory is terminated")
	assert.Nil(t, sn.sessions["gamma"].Conn())
	for _, n := range []fleet.ClusterName{"alpha", "beta"} {
		s, _ := a.Fleet().Get(n)
		assert.Same(t, sn.sessions[n], s, n)
		assert.Same(t, sn.factories[n], s.Factory(), n)
		assert.Zero(t, sn.pfs[n].stops.Load(), n)
	}
	assert.Equal(t, alpha, requests(e, "alpha"))
	assert.Equal(t, beta, requests(e, "beta"))
	eventually(t, "the summary", func() bool { return hasFlash(e, direct, "Removed gamma | Fleet ad-hoc: 2/2 clusters ready") })
}

func TestAdjustRemoveDownToOneLeavesTheFleet(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	e.dial(t)
	direct := captureFlash(t, e.app)
	a := e.app
	sn := takeSnapshot(a)

	require.NoError(t, adjust(t, a, "-beta"))

	assert.Equal(t, []string{"alpha"}, names(a))
	assert.False(t, a.isFleet())
	assert.False(t, a.multiCluster())
	assert.Equal(t, []string{"alpha"}, a.Config.FleetSelection().Contexts)
	assert.Nil(t, a.fleetView(), "the header goes back to one cluster")
	assert.Same(t, sn.sessions["alpha"], a.Fleet().Primary())
	assert.Equal(t, int32(1), sn.pfs["beta"].stops.Load())
	eventually(t, "the flash", func() bool { return hasFlash(e, direct, "Removed beta | Using alpha alone") })
	assert.False(t, hasFlash(e, direct, "1/1 clusters ready"))
}

func TestAdjustRemovingThePrimaryPromotesTheNextMember(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	direct := captureFlash(t, e.app)
	a := e.app
	sn := takeSnapshot(a)
	gamma := requests(e, "gamma")

	require.NoError(t, adjust(t, a, "-alpha"))

	assert.Equal(t, []string{"beta", "gamma"}, names(a))
	assert.Equal(t, "beta", a.Config.ActiveContextName())
	assert.Equal(t, "beta", a.Config.FleetSelection().Primary)
	assert.Equal(t, "beta", a.Conn().ActiveContext())
	assert.Equal(t, fleet.ClusterName("beta"), a.Fleet().Primary().Name())
	assert.Same(t, sn.sessions["beta"], a.Fleet().Primary(), "the session is the one it was")
	assert.Same(t, sn.factories["beta"], a.factory)
	assert.Same(t, sn.sessions["beta"].Conn(), a.Conn())
	assert.Equal(t, int32(1), sn.pfs["alpha"].stops.Load())
	assert.Zero(t, sn.pfs["beta"].stops.Load())
	assert.Equal(t, gamma, requests(e, "gamma"), "the other members are not touched")
	eventually(t, "the flash", func() bool {
		return hasFlash(e, direct, "Removed alpha, beta is the new primary | Fleet ad-hoc: 2/2 clusters ready")
	})

	// The promoted primary is the one views and actions go to.
	f, err := a.sessionFactory("")
	require.NoError(t, err)
	assert.Same(t, sn.factories["beta"], f)
}

func TestAdjustRemovingThePrimaryOfAPairLeavesTheFleet(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	e.dial(t)
	direct := captureFlash(t, e.app)
	a := e.app
	sn := takeSnapshot(a)

	require.NoError(t, adjust(t, a, "-alpha"))

	assert.Equal(t, []string{"beta"}, names(a))
	assert.Equal(t, "beta", a.Config.ActiveContextName())
	assert.Same(t, sn.sessions["beta"], a.Fleet().Primary())
	assert.False(t, a.multiCluster())
	eventually(t, "the flash", func() bool { return hasFlash(e, direct, "Removed alpha | Using beta alone") })
}

func TestAdjustRemovingTheLastListedPrimaryWrapsAround(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	a := e.app
	require.NoError(t, adjust(t, a, "^gamma"))
	require.Equal(t, "gamma", a.Config.ActiveContextName())

	require.NoError(t, adjust(t, a, "-gamma"))

	assert.Equal(t, "alpha", a.Config.ActiveContextName())
	assert.Equal(t, []string{"alpha", "beta"}, a.Config.FleetSelection().Contexts)
}

func TestAdjustMixedAddAndRemove(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	a := e.app
	a.Config.SetFleetSelection(sel("alpha", "beta"))
	e.dial(t)
	sn := takeSnapshot(a)

	require.NoError(t, adjust(t, a, "+gamma,-beta"))
	waitReady(t, a, 2)

	assert.Equal(t, []string{"alpha", "gamma"}, names(a))
	assert.Equal(t, []string{"alpha", "gamma"}, a.Config.FleetSelection().Contexts)
	assert.Equal(t, int32(1), sn.pfs["beta"].stops.Load())
	assert.Zero(t, sn.pfs["alpha"].stops.Load())
}

func TestAdjustReplacingThePrimaryWithANewMember(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	runApp(t, e)
	a := e.app

	// The only remaining member is one that is not connected: the app goes
	// through a context switch to it.
	require.NoError(t, adjust(t, a, "+beta,-alpha"))
	waitReady(t, a, 1)

	assert.Equal(t, []string{"beta"}, names(a))
	assert.Equal(t, "beta", a.Config.ActiveContextName())
	assert.Equal(t, []string{"beta"}, a.Config.FleetSelection().Contexts)
	assert.False(t, a.isFleet())
}

func TestAdjustIsRefused(t *testing.T) {
	uu := map[string]struct {
		fleet bool
		arg   string
		err   string
	}{
		"remove_all":        {fleet: true, arg: "-alpha,-beta", err: "can't remove every member"},
		"remove_only_one":   {arg: "-alpha", err: "can't remove every member"},
		"unknown_add":       {arg: "+nope", err: `unknown context "nope"`},
		"unknown_remove":    {fleet: true, arg: "-nope", err: `unknown context "nope"`},
		"unknown_with_good": {arg: "+beta,+nope", err: `unknown context "nope"`},
		"primary_unknown":   {fleet: true, arg: "^nope", err: `unknown context "nope"`},
		"primary_stranger":  {fleet: true, arg: "^gamma", err: "it is not in the fleet. Add it first with +gamma"},
		"primary_single":    {arg: "^beta", err: "it is not in the fleet"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := newFleetApp(t, u.fleet, "alpha", "beta", "gamma")
			if u.fleet {
				e.app.Config.SetFleetSelection(sel("alpha", "beta"))
				e.dial(t)
			}
			a := e.app
			before, sn := a.Config.FleetSelection(), takeSnapshot(a)

			err := adjust(t, a, u.arg)

			require.ErrorContains(t, err, u.err)
			assert.Equal(t, before, a.Config.FleetSelection())
			assert.Len(t, a.Fleet().Sessions(), len(sn.sessions))
			assert.Equal(t, "alpha", a.Config.ActiveContextName())
			assert.Zero(t, requests(e, "gamma"))
			for _, pf := range sn.pfs {
				assert.Zero(t, pf.stops.Load())
			}
		})
	}
}

func TestAdjustResolvesAliases(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	a := e.app
	a.Config.SetFleetSelection(config.FleetSelection{
		Contexts: []string{"alpha", "beta", "gamma"}, Primary: "alpha",
		Aliases: map[string]string{"beta": "bee", "gamma": "gam"},
	})
	e.dial(t)

	require.NoError(t, adjust(t, a, "-bee"))

	assert.Equal(t, []string{"alpha", "gamma"}, names(a))
	assert.Equal(t, map[string]string{"gamma": "gam"}, a.Config.FleetSelection().Aliases, "the alias of the member that left goes")

	require.NoError(t, adjust(t, a, "^gam"))
	assert.Equal(t, "gamma", a.Config.ActiveContextName())
}

func TestAdjustMembershipEndsTheNameOfTheFleet(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	a := e.app
	a.Config.SetFleetSelection(config.FleetSelection{Name: "prod", Contexts: []string{"alpha", "beta", "gamma"}, Primary: "alpha"})
	e.dial(t)

	require.NoError(t, adjust(t, a, "^beta"))
	assert.Equal(t, "prod", a.Config.FleetSelection().Name, "the same members are still the fleet")

	require.NoError(t, adjust(t, a, "-gamma"))
	assert.Empty(t, a.Config.FleetSelection().Name)
	assert.Equal(t, "ad-hoc", fleetLabel(a.Config.FleetSelection()))
}

func TestAdjustCancelsTheDialOfAMemberRemovedMeanwhile(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	a := e.app
	d := &blockingDialer{block: "gamma", entered: make(chan struct{}), canceled: make(chan struct{})}
	a.dialer = d.dial
	a.initFleet()

	require.NoError(t, adjust(t, a, "+beta,+gamma"))
	select {
	case <-d.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("gamma was never dialed")
	}
	waitReady(t, a, 2)

	require.NoError(t, adjust(t, a, "-gamma"))

	select {
	case <-d.canceled:
	case <-time.After(10 * time.Second):
		t.Fatal("the dial of the removed member was not canceled")
	}
	assert.Equal(t, []string{"alpha", "beta"}, names(a))
	beta, _ := a.Fleet().Get("beta")
	assert.Equal(t, fleet.Ready, beta.Health())
}

func TestMakePrimaryRebuildsNothing(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	direct := captureFlash(t, e.app)
	a := e.app
	var restarts atomic.Int32
	a.restartFn = func() { restarts.Add(1) }
	sn := takeSnapshot(a)
	counts := map[string]int{}
	for n := range e.clusters {
		counts[n] = requests(e, n)
	}

	require.NoError(t, adjust(t, a, "^beta"))

	assert.Equal(t, "beta", a.Config.ActiveContextName())
	assert.Equal(t, "beta", a.Config.FleetSelection().Primary)
	assert.Equal(t, []string{"alpha", "beta", "gamma"}, a.Config.FleetSelection().Contexts, "the listed order stays")
	assert.Equal(t, "beta", a.Conn().ActiveContext())
	assert.Equal(t, fleet.ClusterName("beta"), a.Fleet().Primary().Name())
	assert.Same(t, sn.factories["beta"], a.factory)
	assert.Equal(t, []string{"pod-beta"}, podsOf(t, a.factory, "default"))
	for n, s := range sn.sessions {
		got, ok := a.Fleet().Get(n)
		require.True(t, ok)
		assert.Same(t, s, got, n)
		assert.Same(t, sn.factories[n], got.Factory(), n)
		assert.Zero(t, sn.pfs[n].stops.Load(), n)
		if n != "beta" {
			assert.Equal(t, counts[string(n)], requests(e, string(n)), n)
		}
	}
	assert.Positive(t, restarts.Load(), "the views restart on the new primary")
	eventually(t, "the flash", func() bool { return hasFlash(e, direct, "beta is the new primary") })

	// The header describes the fleet with the new primary first.
	v := a.fleetView()
	require.NotNil(t, v)
	assert.Equal(t, "beta", v.Members[0].Name)
	assert.Equal(t, "primary", roleOf(a, "beta"))
	assert.Equal(t, "member", roleOf(a, "alpha"))

	// Making the primary the primary says so and does nothing.
	restarts.Store(0)
	require.NoError(t, adjust(t, a, "^beta"))
	assert.Zero(t, restarts.Load())
	eventually(t, "the flash", func() bool { return hasFlash(e, direct, "beta is already the primary") })
}

func roleOf(a *App, ctx string) string {
	role, _ := a.fleetRole(ctx)

	return role
}

func TestMakePrimaryRefusesAnUnreachableMember(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	a := e.app
	e.clusters["beta"].SetReachable(false)
	e.dial(t)
	before := a.Config.FleetSelection()

	err := adjust(t, a, "^beta")

	require.ErrorContains(t, err, `can't make "beta" the primary`)
	assert.Equal(t, before, a.Config.FleetSelection())
	assert.Equal(t, "alpha", a.Config.ActiveContextName())
}

func TestMakePrimaryRestartsPrimaryOnlyViews(t *testing.T) {
	e := newRouteEnv(t)
	a := e.app
	var restarts atomic.Int32
	a.restartFn = func() { restarts.Add(1) }
	b := e.browser(t, client.NewGVR("v1/pods"))
	pf := NewBrowser(client.PfGVR).(*Browser)
	require.NoError(t, pf.Init(e.ctx()))
	require.NotNil(t, b)

	factoryOf := func(br *Browser) *watch.Factory {
		f, _ := br.prepareContext().Value(internal.KeyFactory).(*watch.Factory)

		return f
	}
	cb, _ := a.Fleet().Get(cB)
	ca, _ := a.Fleet().Get(cA)
	assert.Same(t, ca.Factory(), factoryOf(pf))
	assert.Equal(t, cA, a.primaryTag())

	require.NoError(t, adjust(t, a, "^"+cB))

	assert.Positive(t, restarts.Load())
	assert.Same(t, cb.Factory(), factoryOf(pf), "a restarted primary-only view reads the new primary")
	assert.Equal(t, cB, a.primaryTag())
	assert.True(t, a.isPrimaryPath(pathOf(cB, "default/web")))
	assert.False(t, a.isPrimaryPath(pathOf(cA, "default/web")))
	assert.Error(t, func() error { _, _, err := a.factoryFor(pathOf("nope", "default/web")); return err }())
}

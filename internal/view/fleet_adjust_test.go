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
	assert.Equal(t, "alpha", a.Config.FleetSelection().Current)
	assert.True(t, a.isFleet())
	assert.Same(t, sn.sessions["alpha"], a.currentSession())
	assert.Same(t, sn.factories["alpha"], a.currentSession().Factory())
	assert.Same(t, a.factory, sn.factories["alpha"])
	assert.Zero(t, sn.pfs["alpha"].stops.Load())
	assert.Equal(t, alpha, requests(e, "alpha"), "the current context is not asked anything more")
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
		Name: "prod", Contexts: []string{"alpha", "beta"}, Current: "alpha",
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
	assert.Same(t, sn.sessions["alpha"], a.currentSession())
	assert.Equal(t, int32(1), sn.pfs["beta"].stops.Load())
	eventually(t, "the flash", func() bool { return hasFlash(e, direct, "Removed beta | Using alpha alone") })
	assert.False(t, hasFlash(e, direct, "1/1 clusters ready"))
}

func TestAdjustRemovingTheCurrentContextMovesToTheNextMember(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	direct := captureFlash(t, e.app)
	a := e.app
	sn := takeSnapshot(a)
	gamma := requests(e, "gamma")

	require.NoError(t, adjust(t, a, "-alpha"))

	assert.Equal(t, []string{"beta", "gamma"}, names(a))
	assert.Equal(t, "beta", a.Config.ActiveContextName())
	assert.Equal(t, "beta", a.Config.FleetSelection().Current)
	assert.Equal(t, "beta", a.Conn().ActiveContext())
	assert.Equal(t, fleet.ClusterName("beta"), a.currentSession().Name())
	assert.Same(t, sn.sessions["beta"], a.currentSession(), "the session is the one it was")
	assert.Same(t, sn.factories["beta"], a.factory)
	assert.Same(t, sn.sessions["beta"].Conn(), a.Conn())
	assert.Equal(t, int32(1), sn.pfs["alpha"].stops.Load())
	assert.Zero(t, sn.pfs["beta"].stops.Load())
	assert.Equal(t, gamma, requests(e, "gamma"), "the other members are not touched")
	eventually(t, "the flash", func() bool {
		return hasFlash(e, direct, "Removed alpha, the current context moves to beta | Fleet ad-hoc: 2/2 clusters ready")
	})

	// The next member, now the current context, is the one views and actions go to.
	f, err := a.sessionFactory("")
	require.NoError(t, err)
	assert.Same(t, sn.factories["beta"], f)
}

func TestAdjustRemovingTheCurrentContextOfAPairLeavesTheFleet(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	e.dial(t)
	direct := captureFlash(t, e.app)
	a := e.app
	sn := takeSnapshot(a)

	require.NoError(t, adjust(t, a, "-alpha"))

	assert.Equal(t, []string{"beta"}, names(a))
	assert.Equal(t, "beta", a.Config.ActiveContextName())
	assert.Same(t, sn.sessions["beta"], a.currentSession())
	assert.False(t, a.multiCluster())
	eventually(t, "the flash", func() bool { return hasFlash(e, direct, "Removed alpha | Using beta alone") })
}

func TestAdjustRemovingTheLastListedCurrentContextWrapsAround(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	a := e.app
	require.NoError(t, a.moveCurrent(config.FleetSelection{Contexts: []string{"alpha", "beta", "gamma"}, Current: "gamma"}))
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

func TestAdjustReplacingTheCurrentContextWithANewMember(t *testing.T) {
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
		"remove_all":         {fleet: true, arg: "-alpha,-beta", err: "can't remove every member"},
		"remove_only_one":    {arg: "-alpha", err: "can't remove every member"},
		"unknown_add":        {arg: "+nope", err: `unknown context "nope"`},
		"unknown_remove":     {fleet: true, arg: "-nope", err: `unknown context "nope"`},
		"unknown_with_good":  {arg: "+beta,+nope", err: `unknown context "nope"`},
		"caret_is_no_syntax": {fleet: true, arg: "^beta", err: `unknown context "^beta"`},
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
		Contexts: []string{"alpha", "beta", "gamma"}, Current: "alpha",
		Aliases: map[string]string{"beta": "bee", "gamma": "gam"},
	})
	e.dial(t)

	require.NoError(t, adjust(t, a, "-bee"))

	assert.Equal(t, []string{"alpha", "gamma"}, names(a))
	assert.Equal(t, map[string]string{"gamma": "gam"}, a.Config.FleetSelection().Aliases, "the alias of the member that left goes")

	require.NoError(t, adjust(t, a, "-gam"))
	assert.Equal(t, []string{"alpha"}, names(a))
	assert.Empty(t, a.Config.FleetSelection().Aliases)
}

func TestAdjustMembershipEndsTheNameOfTheFleet(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	a := e.app
	a.Config.SetFleetSelection(config.FleetSelection{Name: "prod", Contexts: []string{"alpha", "beta", "gamma"}, Current: "alpha"})
	e.dial(t)

	require.NoError(t, adjust(t, a, "+beta"))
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

func TestAdjustRemovingTheCurrentContextRefusesAnUnreachableNextMember(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	a := e.app
	e.clusters["beta"].SetReachable(false)
	e.dial(t)
	before := a.Config.FleetSelection()

	err := adjust(t, a, "-alpha")

	require.ErrorContains(t, err, `can't move the current context to "beta"`)
	assert.Equal(t, before, a.Config.FleetSelection())
	assert.Equal(t, "alpha", a.Config.ActiveContextName())
}

func TestMovingTheCurrentContextRestartsSingleClusterViews(t *testing.T) {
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
	assert.Equal(t, cA, a.currentTag())

	require.NoError(t, a.moveCurrent(config.FleetSelection{Contexts: []string{cA, cB}, Current: cB}))

	assert.Positive(t, restarts.Load())
	assert.Same(t, cb.Factory(), factoryOf(pf), "a restarted single cluster view reads the new current context")
	assert.Equal(t, cB, a.currentTag())
	assert.True(t, a.isCurrentPath(pathOf(cB, "default/web")))
	assert.False(t, a.isCurrentPath(pathOf(cA, "default/web")))
	assert.Error(t, func() error { _, _, err := a.factoryFor(pathOf("nope", "default/web")); return err }())
}

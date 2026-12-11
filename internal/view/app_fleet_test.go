// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/clientcmd/api"
)

type flashed struct {
	level model.FlashLevel
	text  string
}

type flashLog struct {
	mx  sync.Mutex
	all []flashed
}

func (l *flashLog) add(lvl model.FlashLevel, msg string) {
	l.mx.Lock()
	defer l.mx.Unlock()
	l.all = append(l.all, flashed{lvl, msg})
}

func (l *flashLog) matching(sub string) []flashed {
	l.mx.Lock()
	defer l.mx.Unlock()

	var out []flashed
	for _, f := range l.all {
		if strings.Contains(f.text, sub) {
			out = append(out, f)
		}
	}

	return out
}

// countingForwarder counts how many times it was stopped.
type countingForwarder struct {
	watch.Forwarder
	id    string
	stops atomic.Int32
}

func (c *countingForwarder) ID() string   { return c.id }
func (c *countingForwarder) Stop()        { c.stops.Add(1) }
func (*countingForwarder) Age() time.Time { return time.Now() }

// forwarderOf is a forwarder of the pod a fleet app's cluster holds. The app
// drops forwarders of pods that are gone, whenever it checks its cluster.
func forwarderOf(cluster string) *countingForwarder {
	return &countingForwarder{id: "default/pod-" + cluster + "|c|80:80"}
}

type fleetEnv struct {
	app      *App
	clusters map[string]*fakecluster.Cluster
	flashes  *flashLog
}

// newFleetApp returns an app connected to names[0], as at startup, with an
// initialized fleet. Each cluster holds a pod named after it.
func newFleetApp(t *testing.T, fleetMode bool, names ...string) *fleetEnv {
	t.Helper()

	return newFleetAppOf(t, fleetMode, nil, names...)
}

// newFleetAppOf is newFleetApp with a kubeconfig that edit changed, before the
// app reads it.
func newFleetAppOf(t *testing.T, fleetMode bool, edit func(*api.Config), names ...string) *fleetEnv {
	t.Helper()
	t.Setenv("HOME", t.TempDir())

	cc := make([]*fakecluster.Cluster, len(names))
	clusters := make(map[string]*fakecluster.Cluster, len(names))
	for i, n := range names {
		cc[i] = fakecluster.New(t, fakecluster.Options{Name: n})
		cc[i].Add(fakecluster.Pod("default", "pod-"+n), fakecluster.Pod("other", "pod-"+n))
		clusters[n] = cc[i]
	}
	kc := fakecluster.Kubeconfig(t, cc...)
	if edit != nil {
		raw, err := clientcmd.LoadFromFile(kc)
		require.NoError(t, err)
		edit(raw)
		require.NoError(t, clientcmd.WriteToFile(*raw, kc))
	}
	conn, err := client.NewConnection(fakecluster.Config(t, kc, names[0]), slog.Default())
	require.NoError(t, err)

	cfg := mock.NewMockConfig(t)
	cfg.SetConnection(conn)
	_, err = cfg.ActivateContext(names[0])
	require.NoError(t, err)
	sel := config.FleetSelection{Contexts: names[:1], Current: names[0]}
	if fleetMode {
		sel.Contexts = names
	}
	cfg.SetFleetSelection(sel)

	a := NewApp(cfg)
	a.factory = watch.NewFactory(conn)
	a.clusterModel = model.NewClusterInfo(a.factory, "v", cfg.K9s)
	a.command = NewCommand(a)
	log := new(flashLog)
	a.flashFn = log.add
	a.initFleet()
	a.initFactory(cfg.ActiveNamespace())
	t.Cleanup(func() {
		a.closeFleet()
		done := make(chan struct{})
		go func() { a.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("fleet goroutines still running")
		}
	})

	return &fleetEnv{app: a, clusters: clusters, flashes: log}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func podsOf(t *testing.T, f *watch.Factory, ns string) []string {
	t.Helper()

	// A list waits for its informer for a moment only, which a loaded machine
	// can outlast: an unsynced cache is not what the cluster holds.
	eventually(t, "the pod informer to sync", func() bool {
		ok, err := f.HasSynced(client.PodGVR, ns)
		return err == nil && ok
	})
	oo, err := f.List(client.PodGVR, ns, true, labels.Everything())
	require.NoError(t, err)
	names := make([]string, 0, len(oo))
	for _, o := range oo {
		names = append(names, o.(interface{ GetName() string }).GetName())
	}

	return names
}

func (e *fleetEnv) dial(t *testing.T) {
	t.Helper()

	e.app.startFleet(t.Context())
	select {
	case <-e.app.dialDone:
	case <-time.After(15 * time.Second):
		t.Fatal("fleet dial did not complete")
	}
}

func TestInitFleetSingle(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	a := e.app

	require.NotNil(t, a.Fleet())
	ss := a.Fleet().Sessions()
	require.Len(t, ss, 1)
	assert.Same(t, a.Conn(), ss[0].Conn())
	assert.Same(t, a.factory, ss[0].Factory())
	assert.Same(t, a.factory, a.currentSession().Factory())
	assert.Equal(t, fleet.Ready, ss[0].Health())
	assert.True(t, a.ConOK())
	assert.Equal(t, []string{"pod-alpha"}, podsOf(t, a.factory, "default"))

	// Nothing to dial in single mode.
	a.startFleet(t.Context())
	assert.Nil(t, a.dialDone)
}

func TestInitFleetWithoutConnection(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	a := e.app
	e.clusters["alpha"].SetReachable(false)
	a.Conn().CheckConnectivity()
	require.False(t, a.Conn().ConnectionOK())

	a.initFleet()
	assert.Empty(t, a.Fleet().Sessions())
	assert.Nil(t, a.currentSession())
	assert.True(t, a.ConOK())
	require.NoError(t, a.refreshCluster(t.Context()))
}

func TestDialFleet(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)

	ss := e.app.Fleet().Sessions()
	require.Len(t, ss, 3)
	assert.Len(t, e.app.Fleet().Ready(), 3)
	for _, s := range ss {
		assert.Equal(t, fleet.Ready, s.Health(), s.Name())
		assert.Equal(t, []string{"pod-" + string(s.Name())}, podsOf(t, s.Factory(), "default"))
		assert.NotNil(t, s.Meta().Lookup("po"), "meta of %s", s.Name())
	}
	assert.Same(t, e.app.factory, e.app.currentSession().Factory())

	got := e.flashes.matching("Fleet ")
	require.Len(t, got, 1)
	assert.Equal(t, flashed{model.FlashInfo, "Fleet ad-hoc: 3/3 clusters ready"}, got[0])
}

func TestDialFleetNamed(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	sel := e.app.Config.FleetSelection()
	sel.Name = "prod"
	e.app.Config.SetFleetSelection(sel)
	e.dial(t)

	assert.Equal(t, []flashed{{model.FlashInfo, "Fleet prod: 2/2 clusters ready"}}, e.flashes.matching("Fleet "))
}

func TestDialFleetMemberUnreachableThenRecovers(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.clusters["gamma"].SetReachable(false)
	e.dial(t)
	a := e.app

	assert.Len(t, a.Fleet().Ready(), 2)
	g, ok := a.Fleet().Get("gamma")
	require.True(t, ok)
	assert.Equal(t, fleet.Failed, g.Health())
	assert.Nil(t, g.Factory())
	assert.True(t, a.ConOK(), "the current context is unaffected")

	got := e.flashes.matching("Fleet ")
	require.Len(t, got, 1)
	assert.Equal(t, model.FlashWarn, got[0].level)
	assert.Contains(t, got[0].text, "2/3 clusters ready")
	assert.Contains(t, got[0].text, "gamma")

	// Not recovered while it is down: no flash, no hot loop.
	a.checkFleet(t.Context())
	assert.Equal(t, fleet.Failed, g.Health())
	assert.Empty(t, e.flashes.matching("is back"))

	e.clusters["gamma"].SetReachable(true)
	a.checkFleet(t.Context())
	eventually(t, "gamma ready", func() bool { return g.Health() == fleet.Ready })
	assert.Equal(t, []string{"pod-gamma"}, podsOf(t, g.Factory(), "default"))
	assert.NotNil(t, g.Meta().Lookup("po"))
	assert.Len(t, e.flashes.matching("Cluster gamma is back"), 1)
}

func TestFleetMemberGoesDown(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	a := e.app
	b, _ := a.Fleet().Get("beta")

	e.clusters["beta"].SetReachable(false)
	for range int(a.Config.K9s.MaxConnRetry) + 2 {
		a.checkFleet(t.Context())
	}
	assert.NotEqual(t, fleet.Ready, b.Health())
	assert.Equal(t, fleet.Failed, b.Health())
	assert.Equal(t, fleet.Ready, a.currentSession().Health())
	assert.True(t, a.ConOK())

	warns := e.flashes.matching("Cluster beta is unreachable")
	require.Len(t, warns, 1, "one warning per transition")
	assert.Equal(t, model.FlashWarn, warns[0].level)

	// The current context still works through its regular check.
	assert.Equal(t, fleet.Ready, a.currentSession().Check())

	// A fresh transition warns again.
	e.clusters["beta"].SetReachable(true)
	a.checkFleet(t.Context())
	assert.Equal(t, fleet.Ready, b.Health())
	assert.Len(t, e.flashes.matching("Cluster beta is back"), 1)
	e.clusters["beta"].SetReachable(false)
	a.checkFleet(t.Context())
	assert.Len(t, e.flashes.matching("Cluster beta is unreachable"), 2)
}

func TestSlowMemberDoesNotDelayTheCurrentContext(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	e.dial(t)
	a := e.app
	a.checkTimeout = 100 * time.Millisecond

	// The current context is down, but a member that was live answers for the fleet:
	// the app as a whole is not unreachable.
	e.clusters["alpha"].SetReachable(false)
	e.clusters["beta"].SetLatency(2 * time.Second)
	start := time.Now()
	require.NoError(t, a.refreshCluster(t.Context()))
	assert.Less(t, time.Since(start), time.Second)
	assert.Equal(t, fleet.Degraded, a.currentSession().Health(), "current context was checked")

	// A synchronous round gives up waiting at the bound.
	start = time.Now()
	a.checkFleet(t.Context())
	assert.Less(t, time.Since(start), time.Second)

	// While a member is still being checked, rounds skip it.
	assert.False(t, a.beginCheck("beta"))
	e.clusters["beta"].SetLatency(0)
}

func TestSwitchNamespaceReachesEverySession(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	a := e.app

	// Loading resources made the informers cluster wide: start from scratch.
	for _, s := range a.Fleet().Sessions() {
		s.Factory().Terminate()
		assert.Nil(t, s.Factory().FactoryFor("other"), s.Name())
	}
	require.NoError(t, a.switchNS("other"))
	for _, s := range a.Fleet().Sessions() {
		assert.NotNil(t, s.Factory().FactoryFor("other"), s.Name())
		assert.Equal(t, []string{"pod-" + string(s.Name())}, podsOf(t, s.Factory(), "other"))
	}
}

func TestSwapConnectionCollapsesFleet(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	a := e.app
	pfs := make(map[fleet.ClusterName]*countingForwarder)
	for _, s := range a.Fleet().Sessions() {
		pf := forwarderOf(string(s.Name()))
		s.Factory().AddForwarder(pf)
		pfs[s.Name()] = pf
	}
	oldFactory := a.factory
	beta, _ := a.Fleet().Get("beta")
	betaFactory := beta.Factory()

	_, err := a.swapConnection("beta")
	require.NoError(t, err)

	ss := a.Fleet().Sessions()
	require.Len(t, ss, 1)
	assert.Equal(t, fleet.ClusterName("beta"), ss[0].Name())
	assert.Same(t, a.Conn(), ss[0].Conn())
	assert.Same(t, a.factory, ss[0].Factory())
	assert.NotSame(t, betaFactory, a.factory, "the new current context gets a fresh factory")
	assert.NotSame(t, oldFactory, a.factory)
	for n, pf := range pfs {
		assert.Equal(t, int32(1), pf.stops.Load(), "%s factory terminated exactly once", n)
	}
	sel := a.Config.FleetSelection()
	assert.False(t, sel.IsFleet())
	assert.Equal(t, []string{"beta"}, sel.Contexts)
	assert.Equal(t, "beta", sel.Current)
	assert.True(t, a.ConOK())

	// The collapsed fleet does not dial again.
	a.startFleet(t.Context())
	assert.Len(t, a.Fleet().Sessions(), 1)
}

func TestSwapConnectionSingleModeReplacesSession(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")
	a := e.app
	pf := forwarderOf("alpha")
	a.factory.AddForwarder(pf)

	_, err := a.swapConnection("beta")
	require.NoError(t, err)

	require.Len(t, a.Fleet().Sessions(), 1)
	s := a.currentSession()
	assert.Equal(t, fleet.ClusterName("beta"), s.Name())
	assert.Same(t, a.factory, s.Factory())
	assert.Equal(t, int32(1), pf.stops.Load())

	// Switching to the context already in use must not trip on the old session.
	_, err = a.swapConnection("beta")
	require.NoError(t, err)
	require.Len(t, a.Fleet().Sessions(), 1)
	assert.Same(t, a.factory, a.currentSession().Factory())
}

func TestFailedSwapLeavesFleetIntact(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	a := e.app
	before := a.Fleet().Sessions()
	factories := make([]*watch.Factory, len(before))
	pfs := make([]*countingForwarder, len(before))
	for i, s := range before {
		factories[i] = s.Factory()
		pfs[i] = forwarderOf(string(s.Name()))
		factories[i].AddForwarder(pfs[i])
	}
	selBefore := a.Config.FleetSelection()

	e.clusters["gamma"].SetReachable(false)
	for _, name := range []string{"nope", "gamma"} {
		_, err := a.swapConnection(name)
		require.Error(t, err, name)

		after := a.Fleet().Sessions()
		require.Len(t, after, 3)
		for i, s := range after {
			assert.Same(t, before[i], s)
			assert.Same(t, factories[i], s.Factory())
			assert.Zero(t, pfs[i].stops.Load(), "%s factory must not be terminated", s.Name())
		}
		assert.Equal(t, selBefore, a.Config.FleetSelection())
		assert.Equal(t, "alpha", a.Config.ActiveContextName())
	}
}

func TestFleetShutdown(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	a := e.app
	e.clusters["gamma"].SetLatency(time.Minute) // dial hangs

	ctx, cancel := context.WithCancel(t.Context())
	a.startFleet(ctx)
	require.NotNil(t, a.dialDone)
	select {
	case <-a.dialDone:
		t.Fatal("dial finished before shutdown")
	case <-time.After(100 * time.Millisecond):
	}

	cancel()
	a.closeFleet()
	select {
	case <-a.dialDone:
	case <-time.After(10 * time.Second):
		t.Fatal("dial goroutine still running after cancel")
	}
	done := make(chan struct{})
	go func() { a.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("fleet goroutines still running after shutdown")
	}

	assert.Empty(t, a.Fleet().Sessions())
	require.Error(t, a.Fleet().Dial(t.Context(), "beta"), "closed fleet")
	assert.Empty(t, e.flashes.matching("Fleet "), "no summary when interrupted")
}

// TestDialFleetSummaryFlashesAfterRestart makes sure the fleet summary is the
// last thing flashed: the restart of the top view must not cover it.
func TestDialFleetSummaryFlashesAfterRestart(t *testing.T) {
	uu := map[string]struct {
		down    bool
		lvl     model.FlashLevel
		summary string
	}{
		"healthy":  {lvl: model.FlashInfo, summary: "3/3 clusters ready"},
		"degraded": {down: true, lvl: model.FlashWarn, summary: "2/3 clusters ready"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := newFleetApp(t, true, "alpha", "beta", "gamma")
			if u.down {
				e.clusters["gamma"].SetReachable(false)
			}
			var (
				mx     sync.Mutex
				events []string
			)
			rec := func(s string) {
				mx.Lock()
				defer mx.Unlock()
				events = append(events, s)
			}
			e.app.restartFn = func() { rec("restart") }
			e.app.flashFn = func(_ model.FlashLevel, msg string) { rec("flash:" + msg) }
			e.dial(t)

			mx.Lock()
			defer mx.Unlock()
			require.Len(t, events, 2)
			assert.Equal(t, "restart", events[0])
			assert.Contains(t, events[1], "flash:Fleet ad-hoc: "+u.summary)
		})
	}
}

func TestQuietNextViewSkipsViewingFlash(t *testing.T) {
	b := NewBrowser(client.PodGVR).(*Browser)
	assert.False(t, b.quiet.Load())
	b.quietNextView()
	assert.True(t, b.quiet.Load())
	assert.True(t, b.quiet.Swap(false), "consumed by the first paint")
	assert.False(t, b.quiet.Load())
}

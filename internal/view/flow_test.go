// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/draw"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/mattn/go-runewidth"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/tools/clientcmd/api"
)

var shopWeb = flow.ServiceRef{Namespace: "shop", Name: "web"}

// flowApp is a fleet where web is a service of alpha and beta.
func flowApp(t *testing.T) *fleetEnv {
	t.Helper()

	e := meshApp(t)
	for _, n := range []string{"alpha", "beta"} {
		svc := fakecluster.NewObject("v1", "Service", "shop", "web")
		svc.Object["spec"] = map[string]any{"selector": map[string]any{"app": "web"}}
		e.clusters[n].Add(fakecluster.NewObject("v1", "Namespace", "", "shop"), svc)
	}

	return e
}

func flowView(t *testing.T, e *fleetEnv) *Flow {
	t.Helper()

	v := NewFlowOf(client.FlowGVR, shopWeb)
	require.NoError(t, v.Init(context.WithValue(context.Background(), internal.KeyApp, e.app)))
	f, ok := v.(*Flow)
	require.True(t, ok)

	return f
}

// snapshotOf is what the view is told of: web in alpha and beta, two pods each,
// and gamma which has no data.
func snapshotOf() *flow.Snapshot {
	at := time.Date(2025, 1, 2, 3, 4, 5, 0, time.UTC)
	cl := func(n string) flow.ClusterRef { return flow.ClusterRef{Name: n, MeshID: n} }
	pods := func(n string) []flow.PodInfo {
		w := flow.Workload{Kind: "Deployment", Name: "web-v1"}
		return []flow.PodInfo{{Name: "web-v1-6f8d9c7b54-" + n + "1", Ready: true, Workload: w}, {Name: "web-v1-6f8d9c7b54-" + n + "2", Ready: true, Workload: w}}
	}
	live := func(n string, rps float64) flow.Sample {
		return flow.Sample{
			Cluster: cl(n), Basis: flow.BasisRequests, State: flow.LaneLive, Source: "prom", At: at,
			Inbound: map[string]float64{n: rps}, Errors: map[string]float64{},
		}
	}
	s := flow.Assemble(shopWeb, at, 5*time.Second, time.Minute,
		[]flow.Member{
			{Ref: cl("alpha"), Pods: pods("a"), Synced: true},
			{Ref: cl("beta"), Pods: pods("b"), Synced: true},
			{Ref: cl("gamma"), Synced: true},
		},
		map[string]flow.Sample{
			"alpha": live("alpha", 40), "beta": live("beta", 10),
			"gamma": {Cluster: cl("gamma"), State: flow.LaneNoData, Reason: "no prometheus source"},
		}, nil)

	return &s
}

func TestFlowCommandOpensTheView(t *testing.T) {
	e := flowApp(t)
	a := e.app
	require.NoError(t, a.Config.SetActiveNamespace("shop"))

	t.Run("namespaced", func(t *testing.T) {
		a.gotoResource("flow shop/web", "", true, true)

		f, ok := a.Content.Top().(*Flow)
		require.True(t, ok, "%T", a.Content.Top())
		assert.Equal(t, shopWeb, f.svc)
		f.Stop()
	})

	t.Run("alias in the active namespace", func(t *testing.T) {
		a.gotoResource("inbound web", "", true, true)

		f, ok := a.Content.Top().(*Flow)
		require.True(t, ok, "%T", a.Content.Top())
		assert.Equal(t, shopWeb, f.svc)
		f.Stop()
	})

	t.Run("without a service", func(t *testing.T) {
		before := a.Content.Top()

		a.gotoResource("flow", "", true, true)

		assert.Equal(t, before, a.Content.Top())
		m := nextFlash(t, a)
		assert.Equal(t, model.FlashErr, m.Level)
		assert.Contains(t, m.Text, "flow needs a service")
	})
}

// A single cluster has no fleet to follow a service across: whichever way the
// view is asked for, it says so instead of showing one lane.
func TestFlowIsRefusedOutsideAFleet(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")
	a := e.app
	require.NoError(t, a.Config.SetActiveNamespace("shop"))
	before := a.Content.Top()

	for name, open := range map[string]func(){
		"command": func() { a.gotoResource("flow shop/web", "", true, true) },
		"alias":   func() { a.gotoResource("inbound web", "", true, true) },
		"key":     func() { showFlow(a, "shop/web") },
	} {
		t.Run(name, func(t *testing.T) {
			open()

			assert.Equal(t, before, a.Content.Top())
			m := nextFlash(t, a)
			assert.Equal(t, model.FlashErr, m.Level)
			assert.Contains(t, m.Text, "start k9s with several contexts")
		})
	}
}

// A refused flow is not the view to start with next time: the one that showed
// last stays the one.
func TestRefusedFlowIsNotSavedAsTheActiveView(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")
	a := e.app
	require.NoError(t, a.command.Init(a.Config.ContextAliasesPath()))
	a.gotoResource("dp", "", true, true)
	before := a.Config.ActiveView()
	require.Contains(t, before, "deployments")

	a.gotoResource("flow shop/web", "", true, true)

	assert.Equal(t, before, a.Config.ActiveView())
}

// A start whose saved view is a flow that is refused shows the default view,
// not nothing.
func TestStartWithARefusedFlowFallsBackToTheDefaultView(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")
	a := e.app
	require.NoError(t, a.command.Init(a.Config.ContextAliasesPath()))
	a.Config.SetActiveView("flow shop/web")

	require.NoError(t, a.command.defaultCmd(true))

	require.NotNil(t, a.Content.Top(), "a view shows")
	_, isFlow := a.Content.Top().(*Flow)
	assert.False(t, isFlow)
	assert.NotEqual(t, "flow shop/web", a.Config.ActiveView())
}

// A fleet whose members are still being dialed, as at startup, is a fleet: a
// flow saved in it shows again.
func TestFlowOpensOnAFleetBeingDialed(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	a := e.app
	require.False(t, a.isFleet(), "the members are not dialed")

	a.gotoResource("flow shop/web", "", true, true)

	f, ok := a.Content.Top().(*Flow)
	require.True(t, ok, "%T", a.Content.Top())
	f.Stop()
	assert.Equal(t, "flow shop/web", a.Config.ActiveView())
}

// Outside a fleet the key is not offered, but pressing it says why there is
// nothing to see, as a key that does nothing would not.
func TestShiftIOutsideAFleetExplainsItself(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")
	require.NoError(t, e.app.resMeta().LoadResources(e.app.factory))
	a := e.app
	sv := NewService(client.SvcGVR)
	require.NoError(t, sv.Init(istioCtx(a)))

	act, ok := sv.Actions().Get(ui.KeyShiftI)
	require.True(t, ok, "the key is bound")
	assert.False(t, act.Opts.Visible, "and not offered")

	act.Action(nil)

	m := nextFlash(t, a)
	assert.Equal(t, model.FlashErr, m.Level)
	assert.Contains(t, m.Text, "start k9s with several contexts")
}

func TestShiftIShowsTheInboundTrafficOfTheService(t *testing.T) {
	e := flowApp(t)
	a := e.app

	for _, path := range []string{"shop/web", client.ClusterFQN("beta", "shop/web"), client.GroupFQN("shop/web")} {
		showFlow(a, path)

		f, ok := a.Content.Top().(*Flow)
		require.True(t, ok, "%T", a.Content.Top())
		assert.Equal(t, shopWeb, f.svc, path)
		assert.Equal(t, client.FlowGVR, f.GVR())
	}

	t.Run("bound on services and on the traffic view", func(t *testing.T) {
		sv := NewService(client.SvcGVR)
		require.NoError(t, sv.Init(istioCtx(a)))
		act, ok := sv.Actions().Get(ui.KeyShiftI)
		require.True(t, ok)
		assert.Equal(t, "Inbound", act.Description)
		assert.NotEqual(t, ui.GroupRefuse, act.Opts.Groups, "a row for the service on several clusters is what the view is of")

		tv := NewTraffic(client.TrafficGVR)
		require.NoError(t, tv.Init(istioCtx(a)))
		act, ok = tv.Actions().Get(ui.KeyShiftI)
		require.True(t, ok)
		assert.Equal(t, "Inbound", act.Description)
		assert.False(t, act.Opts.Visible, "the header has no room for it next to the logo")
	})
}

func TestFlowKeys(t *testing.T) {
	e := flowApp(t)
	f := flowView(t, e)
	f.setSnapshot(snapshotOf())

	f.laneCmd(1)(nil)
	assert.Equal(t, draw.Cursor{Lane: 1, Pod: -1}, f.cur)
	f.laneCmd(1)(nil)
	f.laneCmd(1)(nil)
	assert.Equal(t, 2, f.cur.Lane, "the cursor stops at the last lane")

	f.cur = draw.Cursor{Lane: 0, Pod: -1}
	f.SetRect(0, 0, 120, 40)
	f.podCmd(1)(nil)
	f.podCmd(1)(nil)
	f.podCmd(1)(nil)
	assert.Equal(t, draw.Cursor{Lane: 0, Pod: 1}, f.cur, "and at the last pod")
	f.podCmd(-1)(nil)
	f.podCmd(-1)(nil)
	f.podCmd(-1)(nil)
	assert.Equal(t, -1, f.cur.Pod, "moving left of the first pod selects the lane")

	f.laneCmd(1)(nil)
	f.podCmd(1)(nil)
	f.laneCmd(-1)(nil)
	assert.Equal(t, draw.Cursor{Lane: 0, Pod: -1}, f.cur, "a new lane starts on the lane")

	f.barsCmd(nil)
	assert.True(t, f.barsOnly)
	f.podCmd(1)(nil)
	assert.Equal(t, -1, f.cur.Pod, "there are no pods to move among when only the bars show")
	f.barsCmd(nil)
	assert.False(t, f.barsOnly)
}

func TestFlowEnterOnAPodShowsItOnItsCluster(t *testing.T) {
	e := flowApp(t)
	a := e.app
	f := flowView(t, e)
	f.setSnapshot(snapshotOf())
	f.cur = draw.Cursor{Lane: 1, Pod: 1}

	require.Nil(t, f.enterCmd(nil))

	top, ok := a.Content.Top().(ResourceViewer)
	require.True(t, ok, "%T", a.Content.Top())
	assert.Equal(t, "Pod", top.Name())
	ctx := top.GetContextFn()(context.Background())
	assert.Equal(t, "beta", ctx.Value(internal.KeyClusterPin), "pinned to the cluster of the lane")
	ns, own := browserOf(t, top).ownNamespace()
	assert.True(t, own)
	assert.Equal(t, "shop", ns)
	assert.Equal(t, `(^|\s)web-v1-6f8d9c7b54-b2(\s|$)`, browserOf(t, top).CmdBuff().GetText())
}

func TestFlowEnterOnALaneShowsThePodsOfTheServiceThere(t *testing.T) {
	e := flowApp(t)
	a := e.app
	f := flowView(t, e)
	f.setSnapshot(snapshotOf())
	f.cur = draw.Cursor{Lane: 0, Pod: -1}

	require.Nil(t, f.enterCmd(nil))

	top, ok := a.Content.Top().(ResourceViewer)
	require.True(t, ok, "%T", a.Content.Top())
	assert.Equal(t, "Pod", top.Name())
	ctx := top.GetContextFn()(context.Background())
	assert.Equal(t, "alpha", ctx.Value(internal.KeyClusterPin))
	assert.Equal(t, "shop/web", ctx.Value(internal.KeyPath))
}

func TestFlowEnterRefusesAClusterThatIsNotThere(t *testing.T) {
	e := flowApp(t)
	f := flowView(t, e)
	s := snapshotOf()
	s.Lanes[0].Cluster.Name = "nowhere"
	f.setSnapshot(s)
	before := e.app.Content.Top()

	f.enterCmd(nil)

	assert.Equal(t, before, e.app.Content.Top())
	m := nextFlash(t, e.app)
	assert.Equal(t, model.FlashErr, m.Level)
	assert.Contains(t, m.Text, `"nowhere"`)
}

func TestFlowDShowsTheTrafficOfTheService(t *testing.T) {
	e := trafficApp(t)
	a := e.app
	require.NoError(t, a.command.Init(a.Config.ContextAliasesPath()))
	f := flowView(t, e)
	f.setSnapshot(snapshotOf())

	f.trafficCmd(nil)

	top, ok := a.Content.Top().(ResourceViewer)
	require.True(t, ok, "%T", a.Content.Top())
	defer top.Stop()
	assert.Equal(t, client.TrafficGVR, top.GVR())
	assert.Equal(t, `shop /(^|\s)web(\s|$)`, trafficFilter("shop/web"))
}

func TestFlowShiftDShowsTheDriftOfThePodsWorkload(t *testing.T) {
	e := flowApp(t)
	a := e.app
	f := flowView(t, e)
	f.setSnapshot(snapshotOf())

	t.Run("no pod selected", func(t *testing.T) {
		f.cur = draw.Cursor{Lane: 0, Pod: -1}
		before := a.Content.Top()

		f.driftCmd(nil)

		assert.Equal(t, before, a.Content.Top())
		assert.Contains(t, nextFlash(t, a).Text, "Select a pod")
	})

	t.Run("a deployment's pod", func(t *testing.T) {
		f.cur = draw.Cursor{Lane: 0, Pod: 0}

		require.Nil(t, f.driftCmd(nil))

		top, ok := a.Content.Top().(*Drift)
		require.True(t, ok, "%T", a.Content.Top())
		assert.Equal(t, []string{"Deployment"}, top.kinds)
		assert.Equal(t, `(^|\s)web-v1(\s|$)`, browserOf(t, top).CmdBuff().GetText())
	})

	t.Run("a stateful set's pod", func(t *testing.T) {
		s := snapshotOf()
		s.Lanes[0].Pods[0].Name, s.Lanes[0].Pods[0].Workload = "shop-db-0", flow.Workload{Kind: "StatefulSet", Name: "shop-db"}
		f.setSnapshot(s)
		f.cur = draw.Cursor{Lane: 0, Pod: 0}

		require.Nil(t, f.driftCmd(nil))

		top, ok := a.Content.Top().(*Drift)
		require.True(t, ok, "%T", a.Content.Top())
		assert.Equal(t, []string{"StatefulSet"}, top.kinds)
		assert.Equal(t, `(^|\s)shop-db(\s|$)`, browserOf(t, top).CmdBuff().GetText())
	})

	for name, u := range map[string]struct {
		w     flow.Workload
		flash string
	}{
		"a bare pod":       {w: flow.Workload{Kind: "Pod", Name: "web-0"}, flash: "not run by a workload"},
		"an unknown owner": {flash: "not known yet"},
		"a job's pod":      {w: flow.Workload{Kind: "Job", Name: "web-job"}, flash: "run by Job web-job"},
	} {
		t.Run(name, func(t *testing.T) {
			s := snapshotOf()
			s.Lanes[0].Pods[0].Name, s.Lanes[0].Pods[0].Workload = "web-0", u.w
			f.setSnapshot(s)
			f.cur = draw.Cursor{Lane: 0, Pod: 0}
			before := a.Content.Top()

			require.Nil(t, f.driftCmd(nil))

			assert.Equal(t, before, a.Content.Top(), "nothing is guessed")
			assert.Contains(t, nextFlash(t, a).Text, u.flash)
		})
	}
}

func TestFlowDrawsTheSnapshot(t *testing.T) {
	e := flowApp(t)
	f := flowView(t, e)
	f.setSnapshot(snapshotOf())

	scr := tcell.NewSimulationScreen("")
	require.NoError(t, scr.Init())
	defer scr.Fini()
	scr.SetSize(120, 40)
	f.SetRect(0, 0, 120, 40)
	f.Draw(scr)
	scr.Show()

	cells, w, h := scr.GetContents()
	var sb strings.Builder
	for y := range h {
		for x := range w {
			if r := cells[y*w+x].Runes; len(r) > 0 && r[0] != 0 {
				sb.WriteRune(r[0])
			}
		}
		sb.WriteByte('\n')
	}
	got := sb.String()
	assert.Contains(t, got, "flow(shop/web)")
	assert.Contains(t, got, "alpha")
	assert.Contains(t, got, "gamma")
	assert.Contains(t, got, "no data")

	f.barsCmd(nil)
	f.Draw(scr)
	scr.Show()
	cells, _, _ = scr.GetContents()
	var compact strings.Builder
	for _, c := range cells {
		if len(c.Runes) > 0 && c.Runes[0] != 0 {
			compact.WriteRune(c.Runes[0])
		}
	}
	assert.NotContains(t, compact.String(), "TREND", "only the bars show")
}

func TestFlowStartStopOwnsTheModel(t *testing.T) {
	e := flowApp(t)
	f := flowView(t, e)

	f.Start()
	first := f.gen
	f.Start()
	assert.Greater(t, f.gen, first, "a restart is a new watch: what the old one had in flight is not for it")

	stale := &flowSink{v: f, gen: first}
	assert.NotEqual(t, f.gen, stale.gen)

	f.Stop()
	f.Stop()
	assert.Nil(t, f.sink)
}

func TestFlowNeedsAService(t *testing.T) {
	e := flowApp(t)

	err := NewFlow(client.FlowGVR).Init(context.WithValue(context.Background(), internal.KeyApp, e.app))

	require.ErrorIs(t, err, errFlowNeedsService)
}

// A key that shows nothing but a flash leaves the view as it was: running. It
// is the page stack that stops a view, when another one is put over it.
func TestFlowKeepsFollowingWhenWhereItGoesToFailsToShow(t *testing.T) {
	e := flowApp(t)
	a := e.app
	ext := fakecluster.NewObject("v1", "Service", "shop", "ext")
	ext.Object["spec"] = map[string]any{"type": "ExternalName", "externalName": "x.example.com"}
	e.clusters["alpha"].Add(ext)

	f := flowView(t, e)
	f.Start()
	defer f.Stop()
	require.NotNil(t, f.sink)
	f.svc = flow.ServiceRef{Namespace: "shop", Name: "ext"}
	f.setSnapshot(snapshotOf())

	t.Run("enter on a lane whose service has no pods", func(t *testing.T) {
		f.cur = draw.Cursor{Lane: 0, Pod: -1}
		before := a.Content.Top()

		f.enterCmd(nil)

		assert.Equal(t, before, a.Content.Top())
		assert.Contains(t, nextFlash(t, a).Text, "external service")
		assert.NotNil(t, f.sink, "the view goes on following")
	})

	t.Run("d where the traffic can't be shown", func(t *testing.T) {
		f.trafficCmd(nil)

		assert.NotNil(t, f.sink)
	})

	t.Run("shift-d on a lane with no pod", func(t *testing.T) {
		f.cur = draw.Cursor{Lane: 0, Pod: -1}

		f.driftCmd(nil)

		assert.NotNil(t, f.sink)
	})
}

// What the model tells may reach the screen out of order: an older picture does
// not replace a newer one.
func TestFlowDropsASnapshotOlderThanTheOneShown(t *testing.T) {
	e := flowApp(t)
	f := flowView(t, e)

	newer, older := snapshotOf(), snapshotOf()
	newer.Seq, older.Seq = 7, 6
	f.setSnapshot(newer)
	f.setSnapshot(older)
	assert.Same(t, newer, f.snap)

	later := snapshotOf()
	later.Seq = 8
	f.setSnapshot(later)
	assert.Same(t, later, f.snap)
}

// Names that take two cells a character keep the frame where it is.
func TestFlowDrawsWideNamesWithoutBreakingTheFrame(t *testing.T) {
	e := flowApp(t)
	f := flowView(t, e)
	s := snapshotOf()
	s.Lanes[0].Cluster.Name = "東京リージョン"
	s.Lanes[0].Cluster.Display = "東京リージョン"
	f.setSnapshot(s)

	scr := tcell.NewSimulationScreen("")
	require.NoError(t, scr.Init())
	defer scr.Fini()
	for _, w := range []int{80, 120} {
		scr.SetSize(w, 40)
		f.SetRect(0, 0, w, 40)
		f.Draw(scr)
		scr.Show()

		cells, cw, h := scr.GetContents()
		for y := 1; y < h-1; y++ {
			c := cells[y*cw+cw-1].Runes
			require.NotEmpty(t, c, "row %d at %d columns", y, w)
			assert.Equal(t, '│', c[0], "right edge of row %d at %d columns", y, w)
		}
	}
}

// The marks that combine with a letter reach the screen with it.
func TestFlowDrawsCombiningMarks(t *testing.T) {
	e := flowApp(t)
	f := flowView(t, e)
	s := snapshotOf()
	s.Lanes[0].Cluster.Display = "région"
	f.setSnapshot(s)

	scr := tcell.NewSimulationScreen("")
	require.NoError(t, scr.Init())
	defer scr.Fini()
	scr.SetSize(120, 40)
	f.SetRect(0, 0, 120, 40)
	f.Draw(scr)
	scr.Show()

	cells, _, _ := scr.GetContents()
	var found bool
	for _, c := range cells {
		found = found || string(c.Runes) == "é"
	}
	assert.True(t, found, "the accent is on the e")
}

// A flag is two runes the screen measures as one cell each, and two cells on
// the canvas: it is not handed to the screen, which would lose count of the row.
func TestFlowDoesNotHandTheScreenAClusterItMeasuresOtherwise(t *testing.T) {
	e := flowApp(t)
	f := flowView(t, e)
	s := snapshotOf()
	s.Lanes[0].Cluster.Display = "🇫🇷-east"
	f.setSnapshot(s)

	scr := tcell.NewSimulationScreen("")
	require.NoError(t, scr.Init())
	defer scr.Fini()
	scr.SetSize(120, 40)
	f.SetRect(0, 0, 120, 40)
	f.Draw(scr)
	scr.Show()

	var all strings.Builder
	cells, w, h := scr.GetContents()
	for y := range h {
		for x := range w {
			rr := cells[y*w+x].Runes
			_, _, _, cw := scr.GetContent(x, y)
			require.Len(t, rr, 1, "one rune a cell at %d,%d: %q", x, y, string(rr))
			require.Equal(t, 1, cw, "one cell a rune at %d,%d: %q", x, y, string(rr))
			all.WriteString(string(rr))
		}
		all.WriteByte('\n')
	}
	assert.Contains(t, all.String(), "? -east", "a mark stands for the flag, over its two cells")
}

// A locale whose ambiguous characters are wide (East Asian width) makes the
// glyphs of the frame, the bars and the arrows two cells to the screen. What is
// painted is the canvas all the same: only a cluster that its first rune does
// not measure is marked, as without such a locale.
func TestFlowPaintsTheCanvasUnderAnEastAsianLocale(t *testing.T) {
	was := runewidth.DefaultCondition.EastAsianWidth
	runewidth.DefaultCondition.EastAsianWidth = true
	t.Cleanup(func() { runewidth.DefaultCondition.EastAsianWidth = was })
	require.Equal(t, 2, runewidth.RuneWidth('─'), "the locale has the frame wide")

	e := flowApp(t)
	f := flowView(t, e)
	s := snapshotOf()
	s.Lanes[0].Cluster.Display = "🇫🇷-east"
	f.setSnapshot(s)
	c, _ := draw.RenderAs(f.snap, f.cur, 120, 40, f.pal, draw.LayoutFor(f.snap, 120, 40))

	scr := tcell.NewSimulationScreen("")
	require.NoError(t, scr.Init())
	defer scr.Fini()
	scr.SetSize(120, 40)
	paintCanvas(scr, 0, 0, c)

	var flags, marks int
	for y := range c.H {
		for x := range c.W {
			cell := c.At(x, y)
			if cell.Width() == 0 {
				continue
			}
			r, _, _, _ := scr.GetContent(x, y)
			if cell.R == '🇫' {
				flags++
			}
			if r == '?' && cell.R != '?' {
				marks++
				continue
			}
			require.Equal(t, string(cell.R), string(r), "at %d,%d", x, y)
		}
	}
	require.Positive(t, flags)
	assert.Equal(t, flags, marks, "the flags only are marked")
	r, _, _, _ := scr.GetContent(0, 0)
	assert.Equal(t, '┌', r)
}

// The clusters a flow command names are the ones the view is of: they are
// selected first, as for any other command.
func TestFlowCommandSelectsTheContextsItNames(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	runApp(t, e)
	a := e.app
	require.Equal(t, []string{"alpha"}, names(a))

	a.gotoResource("flow shop/web @alpha,gamma", "", true, true)

	waitReady(t, a, 2)
	assert.Equal(t, []string{"alpha", "gamma"}, names(a))
	f, ok := a.Content.Top().(*Flow)
	require.True(t, ok, "%T", a.Content.Top())
	assert.Equal(t, shopWeb, f.svc)
	f.Stop()

	t.Run("one that is not there changes nothing", func(t *testing.T) {
		a.gotoResource("flow shop/web @alpha,nope", "", true, true)

		assert.Equal(t, []string{"alpha", "gamma"}, names(a))
	})

	// The service is not the namespace to go to on the new primary.
	t.Run("with another primary", func(t *testing.T) {
		a.gotoResource("flow shop/web @beta,gamma", "", true, true)

		waitReady(t, a, 2)
		assert.Equal(t, []string{"gamma", "beta"}, names(a), "alpha left: gamma, a member already, is the primary")
		assert.NotContains(t, a.Config.ActiveNamespace(), "web")
		f, ok := a.Content.Top().(*Flow)
		require.True(t, ok, "%T", a.Content.Top())
		assert.Equal(t, shopWeb, f.svc)
		f.Stop()
	})
}

// A flow command that is refused leaves the fleet as it was: the clusters it
// names are not selected first.
func TestRefusedFlowCommandChangesNothing(t *testing.T) {
	t.Run("one cluster", func(t *testing.T) {
		e := newFleetApp(t, true, "alpha", "beta")
		e.dial(t)
		flashes := runApp(t, e)
		a := e.app
		require.NoError(t, a.command.Init(a.Config.ContextAliasesPath()))
		require.NoError(t, a.Config.SetActiveNamespace("shop"))
		a.gotoResource("dp", "", true, true)
		top, view, sel := a.Content.Top(), a.Config.ActiveView(), a.Config.FleetSelection()

		a.gotoResource("flow shop/web @beta", "", true, true)

		assertFlowRefused(t, a, flashes, "start k9s with several contexts")
		assert.Equal(t, sel, a.Config.FleetSelection())
		assert.Equal(t, "alpha", a.Config.ActiveContextName())
		assert.Equal(t, []string{"alpha", "beta"}, names(a))
		assert.Same(t, top, a.Content.Top())
		assert.Equal(t, view, a.Config.ActiveView())
	})

	t.Run("no namespace on the new primary", func(t *testing.T) {
		e := newFleetAppOf(t, false, noKubeconfigNamespace, "alpha", "beta", "gamma")
		flashes := runApp(t, e)
		a := e.app
		require.NoError(t, a.command.Init(a.Config.ContextAliasesPath()))
		require.NoError(t, a.Config.SetActiveNamespace("shop"))
		saveNamespaceOf(t, a, "beta", client.NamespaceAll)
		a.gotoResource("dp", "", true, true)
		top, view, sel := a.Content.Top(), a.Config.ActiveView(), a.Config.FleetSelection()

		a.gotoResource("flow web @beta,gamma", "", true, true)

		assertFlowRefused(t, a, flashes, "flow needs a service")
		assert.Equal(t, sel, a.Config.FleetSelection())
		assert.Equal(t, "alpha", a.Config.ActiveContextName())
		assert.Equal(t, "shop", a.Config.ActiveNamespace())
		assert.Equal(t, []string{"alpha"}, names(a))
		assert.Same(t, top, a.Content.Top())
		assert.Equal(t, view, a.Config.ActiveView())
	})
}

// A service named alone is of the namespace the new primary is switched to:
// the one saved for it, not the one active before.
func TestFlowCommandTakesTheNamespaceOfTheNewPrimary(t *testing.T) {
	e := newFleetAppOf(t, false, noKubeconfigNamespace, "alpha", "beta", "gamma")
	runApp(t, e)
	a := e.app
	require.NoError(t, a.Config.SetActiveNamespace(client.NamespaceAll))
	saveNamespaceOf(t, a, "beta", "shop")

	a.gotoResource("flow web @beta,gamma", "", true, true)

	waitReady(t, a, 2)
	assert.Equal(t, "beta", a.Config.ActiveContextName())
	f, ok := a.Content.Top().(*Flow)
	require.True(t, ok, "%T", a.Content.Top())
	assert.Equal(t, shopWeb, f.svc)
	f.Stop()
}

// A flow command that is refused says so and nothing else: what an @istio
// discovery found is told only of a fleet that is applied.
func TestRefusedFlowCommandTellsNothingOfTheMesh(t *testing.T) {
	uu := map[string]bool{
		"the fleet it finds": true,
		"another fleet":      false,
	}
	for k, fleetMode := range uu {
		t.Run(k, func(t *testing.T) {
			e := newFleetApp(t, fleetMode, "alpha", "beta")
			if fleetMode {
				e.dial(t)
			}
			flashes := runApp(t, e)
			a := e.app
			e.clusters["alpha"].Add(remoteSecretFor(t, "istio-system", "r", "beta-id", e.clusters["beta"].URL()))
			require.NoError(t, a.Config.SetActiveNamespace(client.NamespaceAll))
			sel := a.Config.FleetSelection()

			a.gotoResource("flow web @istio", "", true, true)

			assertFlowRefused(t, a, flashes, "flow needs a service")
			assert.Equal(t, sel, a.Config.FleetSelection())
			assert.Empty(t, e.flashes.matching("Istio mesh"))
			assert.Empty(t, a.takeMeshNote([]string{"alpha", "beta"}))
		})
	}
}

// A member that is made the primary keeps the namespace that is active: a
// service named alone is of that one, not of the one saved for the member.
func TestFlowCommandKeepsTheNamespaceOfAPromotedMember(t *testing.T) {
	for _, saved := range []string{client.DefaultNamespace, client.NamespaceAll} {
		t.Run(saved, func(t *testing.T) {
			e := newFleetAppOf(t, true, noKubeconfigNamespace, "alpha", "beta")
			e.dial(t)
			runApp(t, e)
			a := e.app
			require.NoError(t, a.Config.SetActiveNamespace("shop"))
			saveNamespaceOf(t, a, "beta", saved)

			a.gotoResource("flow web @^beta", "", true, true)

			assert.Equal(t, "beta", a.Config.ActiveContextName())
			assert.Equal(t, "shop", a.Config.ActiveNamespace())
			f, ok := a.Content.Top().(*Flow)
			require.True(t, ok, "%T", a.Content.Top())
			assert.Equal(t, shopWeb, f.svc)
			f.Stop()
		})
	}
}

// noKubeconfigNamespace has the contexts of the kubeconfig name no namespace:
// each is then in the one saved for it.
func noKubeconfigNamespace(cfg *api.Config) {
	for _, ct := range cfg.Contexts {
		ct.Namespace = client.BlankNamespace
	}
}

// saveNamespaceOf stores ns as the namespace a context was last in.
func saveNamespaceOf(t *testing.T, a *App, ctxName, ns string) {
	t.Helper()

	ct, err := a.Conn().Config().GetContext(ctxName)
	require.NoError(t, err)
	cfg := data.NewConfig(ct)
	cfg.Context.Namespace.Active = ns
	p := filepath.Join(config.AppContextsDir, data.SanitizeContextSubpath(ct.Cluster, ctxName), data.MainConfigFile)
	require.NoError(t, data.EnsureDirPath(p, data.DefaultDirMod))
	require.NoError(t, data.SaveYAML(p, cfg))
}

func assertFlowRefused(t *testing.T, a *App, flashes func() []model.LevelMessage, msg string) {
	t.Helper()

	eventually(t, "the refusal to flash", func() bool {
		return slices.ContainsFunc(flashes(), func(m model.LevelMessage) bool {
			return m.Level == model.FlashErr && strings.Contains(m.Text, msg)
		})
	})
	_, isFlow := a.Content.Top().(*Flow)
	assert.False(t, isFlow)
}

// screenText is what a view paints on a screen of w x h.
func screenText(t *testing.T, f *Flow) string {
	const w, h = 120, 40
	t.Helper()

	scr := tcell.NewSimulationScreen("")
	require.NoError(t, scr.Init())
	defer scr.Fini()
	scr.SetSize(w, h)
	f.SetRect(0, 0, w, h)
	f.Draw(scr)
	scr.Show()

	cells, _, _ := scr.GetContents()
	var sb strings.Builder
	for y := range h {
		for x := range w {
			if r := cells[y*w+x].Runes; len(r) > 0 && r[0] != 0 {
				sb.WriteRune(r[0])
			}
		}
		sb.WriteByte('\n')
	}

	return sb.String()
}

// throughView is a flow view that is told of a snapshot, whose flashes are read
// as they come.
func throughView(t *testing.T, e *fleetEnv) *Flow {
	t.Helper()

	f := flowView(t, e)
	f.setSnapshot(snapshotOf())
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for {
			select {
			case <-f.app.Flash().Channel():
			case <-done:
				return
			}
		}
	}()

	return f
}

func TestFlowHintsTheChartKeys(t *testing.T) {
	f := flowView(t, flowApp(t))

	var hints []string
	for _, h := range f.Hints() {
		hints = append(hints, h.Mnemonic+" "+h.Description)
	}

	assert.Contains(t, hints, "t Through Time")
	assert.Contains(t, hints, "s Scale Per Lane")
	assert.Contains(t, hints, "b Bars Only")
	for _, k := range []tcell.Key{ui.KeyT, ui.KeyS} {
		_, ok := f.Actions().Get(k)
		assert.True(t, ok)
	}
}

func TestFlowThroughTimeKeysToggleTheModeAndTheScale(t *testing.T) {
	f := throughView(t, flowApp(t))

	assert.False(t, f.through)
	f.keyboard(tcell.NewEventKey(tcell.KeyRune, 't', tcell.ModNone))
	assert.True(t, f.through)
	assert.False(t, f.perLane)
	f.keyboard(tcell.NewEventKey(tcell.KeyRune, 's', tcell.ModNone))
	assert.True(t, f.perLane)
	f.keyboard(tcell.NewEventKey(tcell.KeyRune, 's', tcell.ModNone))
	assert.False(t, f.perLane)
	f.keyboard(tcell.NewEventKey(tcell.KeyRune, 't', tcell.ModNone))
	assert.False(t, f.through)
}

func TestFlowThroughTimeDrawsTheChartInTheFrame(t *testing.T) {
	f := throughView(t, flowApp(t))

	now := screenText(t, f)
	assert.Contains(t, now, "TREND")

	f.throughCmd(nil)
	chart := screenText(t, f)
	assert.Contains(t, chart, "flow(shop/web)[3 clusters", "the title stays")
	assert.Contains(t, chart, "share of 2/3 clusters", "and the bottom line")
	assert.Contains(t, chart, "scale: lanes 0 to", "the body is the chart")
	assert.NotContains(t, chart, "TREND")
	for _, n := range []string{"alpha", "beta", "gamma"} {
		assert.Contains(t, chart, n)
	}
	assert.Contains(t, chart, "no data · no prometheus", "a cluster that can't be read says why")
	assert.Contains(t, chart, "▶ alpha")

	f.scaleCmd(nil)
	assert.Contains(t, screenText(t, f), "scale: each lane to its own max")

	f.throughCmd(nil)
	assert.Contains(t, screenText(t, f), "TREND", "the picture of now is back")
}

func TestFlowThroughTimeMovesTheClusterCursorAndIgnoresPods(t *testing.T) {
	f := throughView(t, flowApp(t))
	f.SetRect(0, 0, 120, 40)
	f.cur = draw.Cursor{Lane: 0, Pod: 1}

	f.throughCmd(nil)
	assert.Equal(t, draw.Cursor{Lane: 0, Pod: -1}, f.cur, "there are no pods in the chart")
	f.podCmd(1)(nil)
	f.podCmd(1)(nil)
	assert.Equal(t, -1, f.cur.Pod)

	f.laneCmd(1)(nil)
	assert.Equal(t, draw.Cursor{Lane: 1, Pod: -1}, f.cur)
	assert.Contains(t, screenText(t, f), "▶ beta")
	assert.NotContains(t, screenText(t, f), "▶ alpha")
	f.laneCmd(1)(nil)
	f.laneCmd(1)(nil)
	assert.Equal(t, 2, f.cur.Lane)
	f.laneCmd(-1)(nil)
	assert.Equal(t, 1, f.cur.Lane)
}

func TestFlowThroughTimeEnterActsOnTheSelectedCluster(t *testing.T) {
	e := flowApp(t)
	a := e.app
	f := throughView(t, e)
	f.throughCmd(nil)
	f.laneCmd(1)(nil)

	require.Nil(t, f.enterCmd(nil))

	top, ok := a.Content.Top().(ResourceViewer)
	require.True(t, ok, "%T", a.Content.Top())
	assert.Equal(t, "Pod", top.Name())
	assert.Equal(t, "beta", top.GetContextFn()(context.Background()).Value(internal.KeyClusterPin))
}

func TestFlowThroughTimeDShowsTheTrafficOfTheService(t *testing.T) {
	e := trafficApp(t)
	a := e.app
	require.NoError(t, a.command.Init(a.Config.ContextAliasesPath()))
	f := throughView(t, e)
	f.throughCmd(nil)
	f.laneCmd(1)(nil)

	f.trafficCmd(nil)

	top, ok := a.Content.Top().(ResourceViewer)
	require.True(t, ok, "%T", a.Content.Top())
	defer top.Stop()
	assert.Equal(t, client.TrafficGVR, top.GVR())
}

func TestFlowThroughTimeKeepsPollingAndBack(t *testing.T) {
	f := throughView(t, flowApp(t))
	f.throughCmd(nil)

	for _, k := range []tcell.Key{tcell.KeyEscape, tcell.KeyEnter, ui.KeyR, ui.KeyD} {
		_, ok := f.Actions().Get(k)
		assert.True(t, ok, "%v", k)
	}
}

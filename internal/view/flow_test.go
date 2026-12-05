// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/k9s/internal/flow/draw"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
		return []flow.PodInfo{{Name: "web-v1-6f8d9c7b54-" + n + "1", Ready: true}, {Name: "web-v1-6f8d9c7b54-" + n + "2", Ready: true}}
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

func TestShiftIShowsTheInboundTrafficOfTheService(t *testing.T) {
	e := flowApp(t)
	a := e.app

	for _, path := range []string{"shop/web", client.ClusterFQN("beta", "shop/web")} {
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

		tv := NewTraffic(client.TrafficGVR)
		require.NoError(t, tv.Init(istioCtx(a)))
		act, ok = tv.Actions().Get(ui.KeyShiftI)
		require.True(t, ok)
		assert.Equal(t, "Inbound", act.Description)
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
	})

	t.Run("a pod", func(t *testing.T) {
		f.cur = draw.Cursor{Lane: 0, Pod: 0}

		require.Nil(t, f.driftCmd(nil))

		top, ok := a.Content.Top().(*Drift)
		require.True(t, ok, "%T", a.Content.Top())
		assert.Equal(t, []string{"Deployment"}, top.kinds)
		assert.Equal(t, `(^|\s)web-v1(\s|$)`, browserOf(t, top).CmdBuff().GetText())
	})

	assert.Equal(t, "web-v1", workloadOf("web-v1-6f8d9c7b54-a1"))
	assert.Equal(t, "web-0", workloadOf("web-0"), "a pod that is not a deployment's is left as it is")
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

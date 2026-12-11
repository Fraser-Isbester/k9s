// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func istioCtx(a *App) context.Context {
	return context.WithValue(context.Background(), internal.KeyApp, a)
}

// fieldsOf returns the rendered fields of the rows of a browser, per row id.
func fieldsOf(b *Browser) map[string][]string {
	out := make(map[string][]string)
	b.GetModel().Peek().RowsRange(func(_ int, re model1.RowEvent) bool {
		out[re.Row.ID] = re.Row.Fields

		return true
	})

	return out
}

func meshApp(t *testing.T) *fleetEnv {
	t.Helper()

	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	require.NoError(t, e.app.resMeta().LoadResources(e.app.factory))

	return e
}

func TestMeshView(t *testing.T) {
	e := meshApp(t)
	a := e.app
	for n, c := range e.clusters {
		ns := fakecluster.NewObject("v1", "Namespace", "", "istio-system")
		ns.SetLabels(map[string]string{"topology.istio.io/network": "net-" + n})
		c.Add(ns)
	}
	e.clusters["alpha"].Add(
		remoteSecretFor(t, "istio-system", "r-b", "beta", e.clusters["beta"].URL()),
		remoteSecretFor(t, "istio-system", "r-g", "gamma", e.clusters["gamma"].URL()),
	)
	e.clusters["beta"].Add(remoteSecretFor(t, "istio-system", "r-a", "alpha", e.clusters["alpha"].URL()))
	e.clusters["gamma"].SetReachable(false)
	a.Config.SetFleetSelection(a.Config.FleetSelection())
	a.Config.K9s.Istio = nil

	v := NewMesh(client.MeshGVR)
	require.NoError(t, v.Init(istioCtx(a)))
	b := browserOf(t, v)
	loadRows(t, b, 3)

	rows := fieldsOf(b)
	require.Len(t, rows, 3)
	assert.Equal(t, []string{"alpha", "live", "-", "2", "net-alpha", "", "", "alpha", ""}, rows["alpha"])
	assert.Equal(t, []string{"beta", "live", "-", "1!", "net-beta", "", "", "beta", ""}, rows["beta"], "beta knows fewer peers than alpha")
	assert.Equal(t, "gamma", rows["gamma"][0])
	assert.Equal(t, "live", rows["gamma"][1], "the health is the fleet's")
	assert.Equal(t, []string{"", "", "", "", ""}, rows["gamma"][2:7], "unreachable: nothing else is known")
	assert.Empty(t, rows["gamma"][8])

	t.Run("enter", func(t *testing.T) {
		mv := v.(*Mesh)
		before := a.Config.ActiveNamespace()
		mv.showIstiod(a, nil, nil, "beta")

		assert.Equal(t, before, a.Config.ActiveNamespace(), "the current context's active namespace is left alone")
		top, ok := a.Content.Top().(ResourceViewer)
		require.True(t, ok, "%T", a.Content.Top())
		ns, own := browserOf(t, top).ownNamespace()
		assert.True(t, own)
		assert.Equal(t, "istio-system", ns)
		assert.Equal(t, "Pod", top.Name())
		ctx := top.GetContextFn()(context.Background())
		assert.Equal(t, "beta", ctx.Value(internal.KeyClusterPin), "pinned to the cluster")
	})
}

func TestMeshViewSingleCluster(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	require.NoError(t, e.app.resMeta().LoadResources(e.app.factory))
	ns := fakecluster.NewObject("v1", "Namespace", "", "istio-system")
	ns.SetLabels(map[string]string{"topology.istio.io/network": "net-1"})
	e.clusters["alpha"].Add(ns)

	v := NewMesh(client.MeshGVR)
	require.NoError(t, v.Init(istioCtx(e.app)))
	b := browserOf(t, v)
	loadRows(t, b, 1)

	rows := fieldsOf(b)
	require.Len(t, rows, 1)
	assert.Equal(t, "net-1", rows["alpha"][4])
}

func deployment(ns, name, image string, replicas int64) *unstructured.Unstructured {
	d := fakecluster.NewObject("apps/v1", "Deployment", ns, name)
	d.Object["spec"] = map[string]any{
		"replicas": replicas,
		"selector": map[string]any{"matchLabels": map[string]any{"app": name}},
		"template": map[string]any{
			"metadata": map[string]any{"labels": map[string]any{"app": name}},
			"spec":     map[string]any{"containers": []any{map[string]any{"name": "app", "image": image}}},
		},
	}
	d.Object["status"] = map[string]any{"readyReplicas": replicas}

	return d
}

func driftApp(t *testing.T) *fleetEnv {
	t.Helper()

	e := meshApp(t)
	for n, c := range e.clusters {
		img := "img:1"
		if n == "beta" {
			img = "img:2"
		}
		c.Add(fakecluster.NewObject("v1", "Namespace", "", "shop"), deployment("shop", "web", img, 3), deployment("shop", "same", "img:1", 1))
	}
	require.NoError(t, e.app.Config.SetActiveNamespace("shop"))
	require.NoError(t, e.app.switchNS("shop"))

	return e
}

func TestDriftView(t *testing.T) {
	e := driftApp(t)
	a := e.app

	v := NewDrift(client.DriftGVR)
	require.NoError(t, v.Init(istioCtx(a)))
	d := v.(*Drift)
	b := browserOf(t, v)
	loadRows(t, b, 2)

	rows := fieldsOf(b)
	require.Len(t, rows, 2)
	web := rows["apps/v1/deployments|shop|web"]
	assert.Equal(t, []string{"Deployment", "shop", "web", "3/3", "2 variants", "3|3|3", "3|3|3", "same", "image"}, web)
	assert.Empty(t, rows["apps/v1/deployments|shop|same"][8])
	assert.Equal(t, "1/2", d.countText(2))

	t.Run("toggle", func(t *testing.T) {
		on := d.toggleCmd(nil)
		assert.Nil(t, on)
		assert.True(t, d.onlyDrifted.Load())
		eventually(t, "only the drifted", func() bool {
			ctx := b.prepareContext()
			return b.GetModel().Refresh(ctx) == nil && b.GetModel().Peek().RowCount() == 1
		})
		assert.Equal(t, "1/2", d.countText(1), "hidden rows still count in the total")
		d.toggleCmd(nil)
		assert.False(t, d.onlyDrifted.Load())
	})

	t.Run("failed-cluster", func(t *testing.T) {
		e.clusters["gamma"].SetReachable(false)
		d.stats.Set(1, 2, []string{"gamma"})
		assert.Equal(t, "1/2 !gamma", d.countText(2))
	})

	t.Run("enter", func(t *testing.T) {
		line, err := workloadCmd("apps/v1/deployments|shop|web")
		require.NoError(t, err)
		assert.Equal(t, `apps/v1/deployments shop /(^|\s)web(\s|$)`, line)

		line, err = workloadCmd("apps/v1/statefulsets|a|db.v2")
		require.NoError(t, err)
		assert.Equal(t, `apps/v1/statefulsets a /(^|\s)db\.v2(\s|$)`, line)

		_, err = workloadCmd("garbage")
		require.Error(t, err)
	})
}

func TestDriftEnterShowsTheMergedTable(t *testing.T) {
	e := driftApp(t)
	a := e.app
	require.NoError(t, a.command.Init(filepath.Join(t.TempDir(), "aliases.yaml")))

	v := NewDrift(client.DriftGVR)
	require.NoError(t, v.Init(istioCtx(a)))
	v.(*Drift).showWorkload(a, nil, nil, "apps/v1/deployments|shop|web")

	top := a.Content.Top()
	require.NotNil(t, top)
	assert.Equal(t, "Deployment", top.Name())
	tv, ok := top.(TableViewer)
	require.True(t, ok, "%T", top)
	assert.Equal(t, "shop", a.Config.ActiveNamespace())
	assert.Equal(t, `(^|\s)web(\s|$)`, tv.GetTable().CmdBuff().GetText())
}

func TestDriftDiff(t *testing.T) {
	e := driftApp(t)
	a := e.app

	v := NewDrift(client.DriftGVR)
	require.NoError(t, v.Init(istioCtx(a)))
	b := browserOf(t, v)
	loadRows(t, b, 2)
	selectPath(t, b, "apps/v1/deployments|shop|web")

	require.Nil(t, v.(*Drift).diffCmd(nil))

	top, ok := a.Content.Top().(*Details)
	require.True(t, ok, "%T", a.Content.Top())
	out := strings.Join(top.model.Peek(), "\n")
	assert.Contains(t, out, "--- alpha\n+++ beta\n")
	assert.Contains(t, out, "\n-  - image: img:1\n")
	assert.Contains(t, out, "\n+  - image: img:2\n")
	assert.NotContains(t, out, "gamma", "gamma agrees with alpha")
}

func TestDriftRefusesASingleCluster(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	require.NoError(t, e.app.resMeta().LoadResources(e.app.factory))
	flashed := captureFlash(t, e.app)

	err := NewDrift(client.DriftGVR).Init(istioCtx(e.app))

	require.ErrorContains(t, err, "drift needs more than one cluster")
	eventually(t, "the flash", func() bool {
		for _, m := range flashed() {
			if m.Level == model.FlashErr && m.Text == "drift needs more than one cluster" {
				return true
			}
		}

		return false
	})
}

func TestDriftExtender(t *testing.T) {
	t.Run("fleet", func(t *testing.T) {
		e := driftApp(t)
		a := e.app
		v := NewDeploy(client.DpGVR)
		require.NoError(t, v.Init(istioCtx(a)))

		act, ok := v.Actions().Get(ui.KeyShiftD)
		require.True(t, ok, "the drift action is bound")
		assert.Equal(t, "Drift", act.Description)

		require.Nil(t, act.Action(nil))
		d, ok := a.Content.Top().(*Drift)
		require.True(t, ok, "%T", a.Content.Top())
		assert.Equal(t, []string{"Deployment"}, d.kinds, "drift of the kind of the table")
	})

	t.Run("single", func(t *testing.T) {
		e := newFleetApp(t, false, "alpha")
		require.NoError(t, e.app.resMeta().LoadResources(e.app.factory))
		v := NewDeploy(client.DpGVR)
		require.NoError(t, v.Init(istioCtx(e.app)))

		_, ok := v.Actions().Get(ui.KeyShiftD)
		assert.False(t, ok, "no drift with a single cluster")
	})
}

func TestWorkloadFilterIsExact(t *testing.T) {
	line, err := workloadCmd("apps/v1/deployments|shop|web")
	require.NoError(t, err)
	filter, ok := cmd.NewInterpreter(line).FilterArg()
	require.True(t, ok)

	h := model1.Header{{Name: "NAMESPACE"}, {Name: "NAME"}, {Name: "CLUSTER"}, {Name: "READY"}}
	re := model1.NewRowEvents(4)
	for _, f := range [][]string{
		{"shop", "web", "alpha", "3/3"},
		{"shop", "web", "beta", "3/3"},
		{"shop", "web-2", "alpha", "1/1"},
		{"shop", "frontend-web", "alpha", "1/1"},
		{"shop", "api", "alpha", "1/1"},
	} {
		re.Add(&model1.RowEvent{Row: model1.Row{ID: f[2] + "/" + f[0] + "/" + f[1], Fields: f}})
	}
	td := model1.NewTableDataWithRows(client.DpGVR, h, re)

	var ids []string
	td.Filter(model1.FilterOpts{Filter: filter}).RowsRange(func(_ int, e model1.RowEvent) bool {
		ids = append(ids, e.Row.ID)
		return true
	})

	assert.ElementsMatch(t, []string{"alpha/shop/web", "beta/shop/web"}, ids)
}

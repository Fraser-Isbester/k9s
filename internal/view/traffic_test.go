// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

func trafficService(c *fakecluster.Cluster, name string, ready ...bool) {
	c.Add(fakecluster.NewObject("v1", "Namespace", "", "shop"), fakecluster.NewObject("v1", "Service", "shop", name))
	sl := fakecluster.NewObject("discovery.k8s.io/v1", "EndpointSlice", "shop", name+"-x")
	sl.SetLabels(map[string]string{"kubernetes.io/service-name": name})
	eps := make([]any, len(ready))
	for i, r := range ready {
		eps[i] = map[string]any{"addresses": []any{"10.0.0.1"}, "zone": "z" + string(rune('a'+i)), "conditions": map[string]any{"ready": r}}
	}
	sl.Object["endpoints"] = eps
	c.Add(sl)
}

func trafficRule(c *fakecluster.Cluster, outlier bool) {
	dr := fakecluster.NewObject("networking.istio.io/v1", "DestinationRule", "shop", "web")
	tp := map[string]any{"loadBalancer": map[string]any{"localityLbSetting": map[string]any{
		"failover": []any{map[string]any{"from": "a", "to": "b"}},
	}}}
	if outlier {
		tp["outlierDetection"] = map[string]any{"consecutive5xxErrors": int64(5)}
	}
	dr.Object["spec"] = map[string]any{"host": "web", "trafficPolicy": tp}
	c.Add(dr)
}

// trafficApp is a fleet where web is healthy in alpha, has lost outlier
// detection in beta and has nothing ready in gamma; db is in alpha only.
func trafficApp(t *testing.T) *fleetEnv {
	t.Helper()

	e := meshApp(t)
	for _, c := range e.clusters {
		c.AddResource(metav1.APIResource{Name: "endpointslices", Kind: "EndpointSlice", Namespaced: true}, schema.GroupVersion{Group: "discovery.k8s.io", Version: "v1"})
		c.AddCRD("networking.istio.io", "v1", "destinationrules", "DestinationRule", true)
		c.AddCRD("networking.istio.io", "v1", "virtualservices", "VirtualService", true)
	}
	for _, c := range e.clusters {
		gw := fakecluster.NewObject("v1", "Service", "istio-system", "eastwest")
		gw.SetLabels(map[string]string{"istio": "eastwestgateway"})
		gw.Object["status"] = map[string]any{"loadBalancer": map[string]any{"ingress": []any{map[string]any{"ip": "192.0.2.1"}}}}
		sl := fakecluster.NewObject("discovery.k8s.io/v1", "EndpointSlice", "istio-system", "eastwest-x")
		sl.SetLabels(map[string]string{"kubernetes.io/service-name": "eastwest"})
		sl.Object["endpoints"] = []any{map[string]any{"addresses": []any{"10.0.0.9"}}}
		c.Add(gw, sl)
	}
	trafficService(e.clusters["alpha"], "web", true, true)
	trafficService(e.clusters["alpha"], "db", true)
	trafficService(e.clusters["beta"], "web", true, true)
	trafficService(e.clusters["gamma"], "web", false)
	trafficRule(e.clusters["alpha"], true)
	trafficRule(e.clusters["beta"], false)
	require.NoError(t, e.app.Config.SetActiveNamespace("shop"))
	require.NoError(t, e.app.switchNS("shop"))

	return e
}

func TestTrafficView(t *testing.T) {
	e := trafficApp(t)
	a := e.app

	v := NewTraffic(client.TrafficGVR)
	require.NoError(t, v.Init(istioCtx(a)))
	tv := v.(*Traffic)
	b := browserOf(t, v)
	loadRows(t, b, 2)

	rows := fieldsOf(b)
	require.Len(t, rows, 2)
	assert.Equal(t, []string{"shop", "web", "no-endpoints,no-outlier,dr-drift", "alpha|beta|gamma", "2/2|2/2|0/1", "locality|locality|none", "0", "za,zb|za,zb|-"}, rows["shop/web"])
	assert.Equal(t, []string{"shop", "db", "single-cluster", "alpha|-   |-", "1/1|  -|  -", "none", "0", "za   |-    |-"}, rows["shop/db"])
	assert.Equal(t, "2/2", tv.countText(2), "the title counts the flagged out of all")

	t.Run("toggle", func(t *testing.T) {
		require.Nil(t, tv.toggleCmd(nil))
		assert.True(t, tv.onlyFlagged.Load())
		eventually(t, "the flagged", func() bool {
			return b.GetModel().Refresh(b.prepareContext()) == nil && b.GetModel().Peek().RowCount() == 2
		})
		tv.toggleCmd(nil)
		assert.False(t, tv.onlyFlagged.Load())
	})

	t.Run("failed-cluster", func(t *testing.T) {
		tv.stats.Set(1, 2, []string{"gamma", "beta(no istio)"})
		assert.Equal(t, "1/2 !gamma,beta(no istio)", tv.countText(2))
	})
}

func TestTrafficOnlyFlagged(t *testing.T) {
	e := trafficApp(t)
	for _, n := range []string{"beta", "gamma"} {
		trafficService(e.clusters[n], "db", true)
	}

	v := NewTraffic(client.TrafficGVR)
	require.NoError(t, v.Init(istioCtx(e.app)))
	tv := v.(*Traffic)
	b := browserOf(t, v)
	tv.onlyFlagged.Store(true)
	loadRows(t, b, 1)

	rows := fieldsOf(b)
	require.Len(t, rows, 1)
	assert.Contains(t, rows, "shop/web")
	assert.Equal(t, "1/2", tv.countText(1))
}

func TestTrafficEnterShowsTheMergedServices(t *testing.T) {
	e := trafficApp(t)
	a := e.app
	require.NoError(t, a.command.Init(filepath.Join(t.TempDir(), "aliases.yaml")))

	v := NewTraffic(client.TrafficGVR)
	require.NoError(t, v.Init(istioCtx(a)))
	v.(*Traffic).showService(a, nil, nil, "shop/web")

	top := a.Content.Top()
	require.NotNil(t, top)
	assert.Equal(t, "Service", top.Name())
	tv, ok := top.(TableViewer)
	require.True(t, ok, "%T", top)
	assert.Equal(t, "shop", a.Config.ActiveNamespace())
	assert.Equal(t, `(^|\s)web(\s|$)`, tv.GetTable().CmdBuff().GetText())
}

func TestTrafficDiff(t *testing.T) {
	e := trafficApp(t)
	a := e.app

	v := NewTraffic(client.TrafficGVR)
	require.NoError(t, v.Init(istioCtx(a)))
	b := browserOf(t, v)
	loadRows(t, b, 2)
	selectPath(t, b, "shop/web")

	require.Nil(t, v.(*Traffic).diffCmd(nil))

	top, ok := a.Content.Top().(*Details)
	require.True(t, ok, "%T", a.Content.Top())
	out := strings.Join(top.model.Peek(), "\n")
	assert.Contains(t, out, "--- alpha\n+++ beta\n")
	assert.Contains(t, out, "\n-  outlierDetection:")
	assert.Contains(t, out, "--- alpha\n+++ gamma\n")
}

func TestTrafficRefusesASingleCluster(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	require.NoError(t, e.app.resMeta().LoadResources(e.app.factory))
	flashed := captureFlash(t, e.app)

	err := NewTraffic(client.TrafficGVR).Init(istioCtx(e.app))

	require.ErrorContains(t, err, "traffic needs more than one cluster")
	eventually(t, "the flash", func() bool {
		for _, m := range flashed() {
			if m.Level == model.FlashErr && m.Text == "traffic needs more than one cluster" {
				return true
			}
		}

		return false
	})
}

func TestTrafficExtender(t *testing.T) {
	t.Run("fleet", func(t *testing.T) {
		e := trafficApp(t)
		v := NewService(client.SvcGVR)
		require.NoError(t, v.Init(istioCtx(e.app)))

		act, ok := v.Actions().Get(ui.KeyShiftT)
		require.True(t, ok, "the traffic action is bound")
		assert.Equal(t, "Traffic", act.Description)
		assert.Equal(t, `shop /(^|\s)web(\s|$)`, trafficFilter("shop/web"))
	})

	t.Run("single", func(t *testing.T) {
		e := newFleetApp(t, false, "alpha")
		require.NoError(t, e.app.resMeta().LoadResources(e.app.factory))
		v := NewService(client.SvcGVR)
		require.NoError(t, v.Init(istioCtx(e.app)))

		_, ok := v.Actions().Get(ui.KeyShiftT)
		assert.False(t, ok, "no traffic with a single cluster")
	})
}

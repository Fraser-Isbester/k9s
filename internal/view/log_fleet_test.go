// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var dpRes = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}

// deployExtender returns the logs extender of a deployment view.
func deployExtender(t *testing.T, e *routeEnv) *LogsExtender {
	t.Helper()

	b := NewBrowser(client.DpGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))
	d := &Deploy{ResourceViewer: b}

	return NewLogsExtender(b, d.logOptions).(*LogsExtender)
}

func podExtender(t *testing.T, e *routeEnv) *LogsExtender {
	t.Helper()

	b := NewBrowser(client.PodGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))
	p := &Pod{ResourceViewer: b}

	return NewLogsExtender(b, p.logOptions).(*LogsExtender)
}

// notes returns the text of the lines the sources only tell something with.
func notes(ss []model.LogSource) []string {
	var out []string
	for _, s := range ss {
		if s.Note != nil {
			out = append(out, string(s.Note.Bytes))
		}
	}

	return out
}

func tailed(ss []model.LogSource) []model.LogSource {
	var out []model.LogSource
	for _, s := range ss {
		if s.Note == nil {
			out = append(out, s)
		}
	}

	return out
}

func TestLogsFleetBuildsASourcePerReadyCluster(t *testing.T) {
	e := newRouteEnv(t)
	lx := deployExtender(t, e)

	lv, err := lx.newFleetLog("default/api")
	require.NoError(t, err)

	ss := lv.model.Sources()
	require.Len(t, ss, 2)
	assert.Empty(t, notes(ss))
	for i, c := range []string{cA, cB} {
		s, ok := e.app.fleet.Get(fleet.ClusterName(c))
		require.True(t, ok)
		assert.Same(t, s.Factory(), ss[i].Factory)
		assert.Equal(t, "default/api", ss[i].Opts.Path, "the path is the plain one")
		assert.Equal(t, c, ss[i].Opts.Cluster)
	}
	assert.Equal(t, "⎈2/2", lv.tally)
	assert.Equal(t, "default/api", lv.titlePath)
}

func TestLogsFleetUsesClusterAliases(t *testing.T) {
	e := newRouteEnv(t)
	sel := e.app.Config.FleetSelection()
	sel.Aliases = map[string]string{cB: "bee"}
	e.app.Config.SetFleetSelection(sel)
	lx := deployExtender(t, e)

	lv, err := lx.newFleetLog("default/api")
	require.NoError(t, err)

	ss := lv.model.Sources()
	require.Len(t, ss, 2)
	assert.Equal(t, cA, ss[0].Opts.Cluster)
	assert.Equal(t, "bee", ss[1].Opts.Cluster)
}

func TestLogsFleetSkipsClusterWithoutTheWorkload(t *testing.T) {
	e := newRouteEnv(t)
	e.b.Delete(dpRes, "default", "api")
	lx := deployExtender(t, e)

	lv, err := lx.newFleetLog("default/api")
	require.NoError(t, err)

	ss := lv.model.Sources()
	require.Len(t, ss, 2)
	tt := tailed(ss)
	require.Len(t, tt, 1)
	assert.Equal(t, cA, tt[0].Opts.Cluster)
	nn := notes(ss)
	require.Len(t, nn, 1, "one line for the skipped cluster")
	assert.Contains(t, nn[0], cB)
	assert.Contains(t, nn[0], "default/api not found")
	assert.False(t, ss[1].Note.IsError, "skipping is told, it is not a failure")
	assert.Equal(t, "⎈1/1 +1n/a", lv.tally, "a cluster without the workload is not an unhealthy one")
	assert.Equal(t, cA, lv.model.LogOptions().Cluster, "a note does not speak for the log")
}

func TestLogsFleetSkipsClusterThatIsNotReady(t *testing.T) {
	e := newRouteEnv(t)
	e.b.SetReachable(false)
	s, ok := e.app.fleet.Get(fleet.ClusterName(cB))
	require.True(t, ok)
	eventually(t, "beta to fail", func() bool { return s.Check() == fleet.Failed })
	lx := deployExtender(t, e)

	lv, err := lx.newFleetLog("default/api")
	require.NoError(t, err)

	assert.Len(t, tailed(lv.model.Sources()), 1)
	nn := notes(lv.model.Sources())
	require.Len(t, nn, 1)
	assert.Contains(t, nn[0], cB)
	assert.Equal(t, "⎈1/2", lv.tally)
}

func TestLogsFleetFromAPodRow(t *testing.T) {
	e := newRouteEnv(t)
	lx := podExtender(t, e)

	lv, err := lx.newFleetLog("default/web")
	require.NoError(t, err)

	ss := tailed(lv.model.Sources())
	require.Len(t, ss, 2)
	for _, s := range ss {
		assert.Equal(t, "default/web", s.Opts.Path)
		assert.Equal(t, "c", s.Opts.Container)
	}
}

func TestLogsFleetNowhere(t *testing.T) {
	e := newRouteEnv(t)
	lx := deployExtender(t, e)

	_, err := lx.newFleetLog("default/nope")
	require.ErrorContains(t, err, "default/nope")
}

func TestLogsFleetTitle(t *testing.T) {
	e := newRouteEnv(t)
	lx := deployExtender(t, e)
	lv, err := lx.newFleetLog("default/api")
	require.NoError(t, err)
	require.NoError(t, lv.Init(e.ctx()))

	assert.Contains(t, lv.GetTitle(), "default/api")
	assert.Contains(t, lv.GetTitle(), "⎈2/2")
}

func TestLogsOfMarkedRowsAcrossClusters(t *testing.T) {
	e := newRouteEnv(t)
	lx := podExtender(t, e)
	paths := []string{pathOf(cB, "default/web"), pathOf(cA, "default/web")}

	lv, err := lx.newMultiLog(paths, false)
	require.NoError(t, err)

	ss := lv.model.Sources()
	require.Len(t, ss, 2)
	for i, c := range []string{cB, cA} {
		s, _ := e.app.fleet.Get(fleet.ClusterName(c))
		assert.Same(t, s.Factory(), ss[i].Factory)
		assert.Equal(t, "default/web", ss[i].Opts.Path)
		assert.Equal(t, c, ss[i].Opts.Cluster)
	}
	assert.Equal(t, "⎈2/2", lv.tally)
	assert.Equal(t, "default/web", lv.titlePath)
}

func TestLogsOfMarkedRowsReportsRowThatFails(t *testing.T) {
	e := newRouteEnv(t)
	lx := podExtender(t, e)
	paths := []string{pathOf(cA, "default/web"), pathOf("nope", "default/web")}

	lv, err := lx.newMultiLog(paths, false)
	require.NoError(t, err)

	ss := lv.model.Sources()
	require.Len(t, ss, 2)
	require.Len(t, tailed(ss), 1)
	assert.Equal(t, cA, tailed(ss)[0].Opts.Cluster)
	nn := notes(ss)
	require.Len(t, nn, 1)
	assert.Contains(t, nn[0], "nope")
	assert.True(t, ss[1].Note.IsError)
	assert.Equal(t, "⎈1/2", lv.tally)

	_, err = lx.newMultiLog(paths[1:], false)
	require.Error(t, err, "nothing left to tail")
}

func TestLogsOfRowDeniedByRBAC(t *testing.T) {
	asK8sMeta(t, client.PodGVR)
	e := newFleetApp(t, true, cA, cB)
	require.NoError(t, e.app.resMeta().LoadResources(e.app.factory))
	e.dial(t)
	e.clusters[cB].Deny("list", "pods")
	b := NewBrowser(client.PodGVR).(*Browser)
	require.NoError(t, b.Init(context.WithValue(context.Background(), internal.KeyApp, e.app)))
	p := &Pod{ResourceViewer: b}
	lx := NewLogsExtender(b, p.logOptions).(*LogsExtender)

	lv, err := lx.newMultiLog([]string{pathOf(cA, "default/pod-"+cA), pathOf(cB, "default/pod-"+cB)}, false)
	require.NoError(t, err, "a denied cluster is no failure of the view")

	ss := lv.model.Sources()
	require.Len(t, tailed(ss), 1)
	nn := notes(ss)
	require.Len(t, nn, 1)
	assert.Contains(t, nn[0], cB)
	assert.True(t, ss[1].Note.IsError)
}

func TestLogsOfARowTellsItsCluster(t *testing.T) {
	e := newRouteEnv(t)
	lx := podExtender(t, e)

	lv, err := lx.newLog(pathOf(cB, "default/web"), false)
	require.NoError(t, err)
	assert.Equal(t, cB, lv.model.LogOptions().Cluster)
	assert.Equal(t, "default/web", lv.model.LogOptions().Path)
}

func TestLogsFleetKey(t *testing.T) {
	e := newRouteEnv(t)
	for _, gvr := range []*client.GVR{client.PodGVR, client.DpGVR} {
		b := NewBrowser(gvr)
		lx := NewLogsExtender(b, func(string, bool) (*dao.LogOptions, error) { return nil, nil }).(*LogsExtender)
		require.NoError(t, b.Init(e.ctx()))

		aa := ui.NewKeyActions()
		lx.bindKeys(aa)
		ka, ok := aa.Get(ui.KeyShiftM)
		require.True(t, ok, gvr.String())
		assert.Equal(t, "Logs Fleet", ka.Description)
		assert.True(t, ka.Opts.Visible)
	}

	for _, gvr := range []*client.GVR{
		client.PodGVR, client.DpGVR, client.StsGVR, client.DsGVR, client.JobGVR, client.SvcGVR,
	} {
		assert.True(t, fleetLoggable(gvr), gvr.String())
	}
	for _, gvr := range []*client.GVR{client.CoGVR, client.RsGVR, client.CjGVR, client.CmGVR} {
		assert.False(t, fleetLoggable(gvr), gvr.String())
	}
}

func TestLogsFleetKeyNotBoundForOneCluster(t *testing.T) {
	asK8sMeta(t, client.PodGVR)
	e := newFleetApp(t, false, "solo")
	require.NoError(t, e.app.resMeta().LoadResources(e.app.factory))
	require.False(t, e.app.isFleet())

	b := NewBrowser(client.PodGVR)
	p := &Pod{ResourceViewer: b}
	lx := NewLogsExtender(b, p.logOptions).(*LogsExtender)
	require.NoError(t, b.Init(context.WithValue(context.Background(), internal.KeyApp, e.app)))

	aa := ui.NewKeyActions()
	lx.bindKeys(aa)
	_, ok := aa.Get(ui.KeyShiftM)
	assert.False(t, ok)
	_, ok = aa.Get(ui.KeyL)
	assert.True(t, ok)
	assert.Nil(t, lx.fleetLogsCmd(nil))

	// Logs of a row carry no cluster.
	lv, err := lx.newLog("default/pod-solo", false)
	require.NoError(t, err)
	assert.Empty(t, lv.model.LogOptions().Cluster)
	assert.Empty(t, lv.tally)
}

func TestLogsExtenderGroupPolicyBeforeFleet(t *testing.T) {
	app := &App{}
	require.False(t, app.isFleet())

	for _, tc := range []struct {
		gvr       *client.GVR
		optionsFn LogOptionsFunc
	}{
		{gvr: client.SvcGVR, optionsFn: nil},
		{gvr: client.DpGVR, optionsFn: func(string, bool) (*dao.LogOptions, error) { return nil, nil }},
		{gvr: client.PodGVR, optionsFn: func(string, bool) (*dao.LogOptions, error) { return nil, nil }},
		{gvr: client.StsGVR, optionsFn: func(string, bool) (*dao.LogOptions, error) { return nil, nil }},
		{gvr: client.DsGVR, optionsFn: func(string, bool) (*dao.LogOptions, error) { return nil, nil }},
		{gvr: client.JobGVR, optionsFn: func(string, bool) (*dao.LogOptions, error) { return nil, nil }},
	} {
		t.Run(tc.gvr.String(), func(t *testing.T) {
			b := NewBrowser(tc.gvr).(*Browser)
			b.app = app
			lx := NewLogsExtender(b, tc.optionsFn).(*LogsExtender)

			aa := ui.NewKeyActions()
			lx.bindKeys(aa)

			for _, key := range []tcell.Key{ui.KeyL, ui.KeyP} {
				ka, ok := aa.Get(key)
				require.True(t, ok)
				assert.Equal(t, ui.GroupFleet, ka.Opts.Groups, "key %v must allow grouped rows before fleet connects", key)
			}
			_, ok := aa.Get(ui.KeyShiftM)
			assert.False(t, ok, "Logs Fleet shortcut should not be bound when not in fleet mode")
		})
	}
}

func TestNewFleetLogOfConcurrentOrder(t *testing.T) {
	e := newRouteEnv(t)
	b := NewBrowser(client.DpGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))
	d := &Deploy{ResourceViewer: b}

	var inFlight atomic.Int32
	bothIn := make(chan struct{})
	lx := NewLogsExtender(b, func(path string, prev bool) (*dao.LogOptions, error) {
		if inFlight.Add(1) == 2 {
			close(bothIn)
		}
		select {
		case <-bothIn:
		case <-time.After(2 * time.Second):
		}

		return d.logOptions(path, prev)
	}).(*LogsExtender)

	lv, err := lx.newFleetLog("default/api")
	require.NoError(t, err)

	select {
	case <-bothIn:
	default:
		t.Fatal("expected newFleetLogOf to resolve cluster log sources concurrently")
	}

	ss := lv.model.Sources()
	require.Len(t, ss, 2)
	assert.Equal(t, cA, ss[0].Opts.Cluster)
	assert.Equal(t, cB, ss[1].Opts.Cluster)
}

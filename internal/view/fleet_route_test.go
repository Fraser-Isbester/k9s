// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/watch"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

var podGVR = schema.GroupVersionResource{Version: "v1", Resource: "pods"}

const (
	cA = "alpha"
	cB = "beta"
)

// routeEnv is a fleet of two clusters that each hold the pod default/web and
// the deployment default/api, labeled with the name of their cluster.
type routeEnv struct {
	*fleetEnv
	a, b *fakecluster.Cluster
}

// asK8sMeta makes the metadata of resources, which other tests in this package
// register as k9s views in the factory-less registry, look like the cluster
// resources they are for the duration of a test.
func asK8sMeta(t *testing.T, gvrs ...*client.GVR) {
	t.Helper()

	m := dao.MetaFor(nil)
	for _, gvr := range gvrs {
		old, err := m.MetaFor(gvr)
		if err != nil {
			continue
		}
		cp := *old
		cp.Categories = nil
		m.RegisterMeta(gvr.String(), &cp)
		t.Cleanup(func() { m.RegisterMeta(gvr.String(), old) })
	}
}

func newRouteEnv(t *testing.T, tweaks ...func(name string, c *fakecluster.Cluster)) *routeEnv {
	t.Helper()
	asK8sMeta(t, client.PodGVR, client.DpGVR, client.NsGVR, client.SvcGVR, client.SecGVR, client.CmGVR)
	t.Setenv("HOME", t.TempDir())

	// The shared contexts dir is set up first: put back before it was, it
	// would be left unset for the tests that follow.
	mock.NewMockConfig(t)
	oldDir := config.AppContextsDir
	config.AppContextsDir = t.TempDir()
	t.Cleanup(func() { config.AppContextsDir = oldDir })

	cc := make([]*fakecluster.Cluster, 0, 2)
	clusters := make(map[string]*fakecluster.Cluster)
	for _, n := range []string{cA, cB} {
		c := fakecluster.New(t, fakecluster.Options{Name: n})
		for _, tweak := range tweaks {
			tweak(n, c)
		}
		// Widgets are listed through the api server on every refresh, which
		// shows when a cluster goes away.
		c.AddCRD("example.com", "v1", "widgets", "Widget", true)
		c.Add(fakecluster.NewObject("example.com/v1", "Widget", "default", "w-"+n))
		po := fullPod("default", "web", map[string]string{"cluster": n, "app": "api"})
		dp := fakecluster.NewObject("apps/v1", "Deployment", "default", "api")
		dp.SetLabels(map[string]string{"cluster": n})
		require.NoError(t, unstructured.SetNestedField(dp.Object, int64(1), "spec", "replicas"))
		require.NoError(t, unstructured.SetNestedStringMap(dp.Object, map[string]string{"app": "api"}, "spec", "selector", "matchLabels"))
		c.Add(po, dp, fakecluster.NewObject("v1", "Namespace", "", "default"))
		if n == cA {
			// A namespace that only alpha knows.
			c.Add(fakecluster.NewObject("v1", "Namespace", "", "only-a"), fullPod("only-a", "solo", nil))
		}
		cc, clusters[n] = append(cc, c), c
	}
	kc := fakecluster.Kubeconfig(t, cc...)
	kcfg := fakecluster.Config(t, kc, cA)
	conn, err := client.NewConnection(kcfg, slog.Default())
	require.NoError(t, err)

	cfg := config.NewConfig(kcfg)
	cfg.SetConnection(conn)
	_, err = cfg.ActivateContext(cA)
	require.NoError(t, err)
	cfg.SetFleetSelection(config.FleetSelection{Contexts: []string{cA, cB}, Current: cA})
	// What these tests are about is rows of a cluster each, see TestGroupedRows.
	perCluster := false
	cfg.K9s.FleetView = &config.FleetView{Grouped: &perCluster}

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
		a.wg.Wait()
	})

	// What the UI would show of errors flashed straight at the user.
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for {
			select {
			case <-done:
				return
			case m := <-a.Flash().Channel():
				if !m.IsClear() {
					log.add(m.Level, m.Text)
				}
			}
		}
	}()

	e := &routeEnv{fleetEnv: &fleetEnv{app: a, clusters: clusters, flashes: log}, a: clusters[cA], b: clusters[cB]}
	require.NoError(t, a.resMeta().LoadResources(a.factory))
	e.dial(t)
	require.True(t, a.isFleet())
	require.NoError(t, a.Config.SetActiveNamespace("default"))
	require.NoError(t, a.switchNS("default"))

	return e
}

// setContextRO stores the read-only setting of a context's configuration.
func (r *routeEnv) setContextRO(t *testing.T, ctxName string, ro bool) {
	t.Helper()

	cl := r.app.Conn().Config()
	ct, err := cl.GetContext(ctxName)
	require.NoError(t, err)
	cfg := data.NewConfig(ct)
	cfg.Context.ReadOnly = &ro
	path := filepath.Join(config.AppContextsDir, data.SanitizeContextSubpath(ct.Cluster, ctxName), data.MainConfigFile)
	require.NoError(t, data.NewDir(config.AppContextsDir).Save(path, cfg))
}

// fullPod is a pod the pod renderer can make a row of.
func fullPod(ns, name string, lbl map[string]string) *unstructured.Unstructured {
	po := fakecluster.Pod(ns, name)
	po.SetLabels(lbl)
	po.Object["spec"] = map[string]any{
		"nodeName":   "node-1",
		"containers": []any{map[string]any{"name": "c", "image": "img"}},
	}
	po.Object["status"] = map[string]any{"phase": "Running"}

	return po
}

func (r *routeEnv) ctx() context.Context {
	return context.WithValue(context.Background(), internal.KeyApp, r.app)
}

// browser returns an initialized browser whose table has been filled once.
func (r *routeEnv) browser(t *testing.T, gvr *client.GVR) *Browser {
	t.Helper()

	b := NewBrowser(gvr).(*Browser)
	require.NoError(t, b.Init(r.ctx()))
	loadRows(t, b, 2)

	return b
}

// load refreshes the model until it holds at least want rows, then shows them.
func loadRows(t *testing.T, b *Browser, want int) {
	t.Helper()

	ctx := b.prepareContext()
	eventually(t, "rows", func() bool {
		return b.GetModel().Refresh(ctx) == nil && b.GetModel().Peek().RowCount() >= want
	})
	md := b.GetModel().Peek()
	b.UpdateUI(b.Update(md, false), md)
}

// selectPath selects the row of a path.
func selectPath(t *testing.T, b *Browser, path string) {
	t.Helper()

	for row := 1; row < b.GetRowCount(); row++ {
		b.Select(row, 0)
		if b.GetSelectedItem() == path {
			return
		}
	}
	t.Fatalf("row %q not found in %v", path, rowIDs(b))
}

func rowIDs(b *Browser) []string {
	var out []string
	md := b.GetModel().Peek()
	md.RowsRange(func(_ int, re model1.RowEvent) bool {
		out = append(out, re.Row.ID)

		return true
	})

	return out
}

func count(c *fakecluster.Cluster, method, sub string) int {
	var n int
	for _, rq := range c.Requests() {
		if rq.Method == method && strings.Contains(rq.Path, sub) {
			n++
		}
	}

	return n
}

var widgetGVR = client.NewGVR("example.com/v1/widgets")

func pathOf(cluster, p string) string { return client.ClusterFQN(cluster, p) }

func TestMergedBrowserRows(t *testing.T) {
	e := newRouteEnv(t)

	t.Run("pods", func(t *testing.T) {
		b := e.browser(t, client.PodGVR)
		assert.ElementsMatch(t, []string{pathOf(cA, "default/web"), pathOf(cB, "default/web")}, rowIDs(b))

		selectPath(t, b, pathOf(cA, "default/web"))
		assert.Equal(t, pathOf(cA, "default/web"), b.GetSelectedItem())
		selectPath(t, b, pathOf(cB, "default/web"))
		assert.Equal(t, pathOf(cB, "default/web"), b.GetSelectedItem())
		assert.Equal(t, []string{pathOf(cB, "default/web")}, b.GetSelectedItems())
	})

	t.Run("deployments", func(t *testing.T) {
		b := e.browser(t, client.DpGVR)
		assert.ElementsMatch(t, []string{pathOf(cA, "default/api"), pathOf(cB, "default/api")}, rowIDs(b))
	})
}

func TestResolve(t *testing.T) {
	e := newRouteEnv(t)
	a := e.app
	sa, _ := a.fleet.Get(cA)
	sb, _ := a.fleet.Get(cB)

	s, plain, err := a.resolve("default/web")
	require.NoError(t, err)
	assert.Same(t, sa, s)
	assert.Equal(t, "default/web", plain)

	s, plain, err = a.resolve(pathOf(cB, "default/web"))
	require.NoError(t, err)
	assert.Same(t, sb, s)
	assert.Equal(t, "default/web", plain)

	_, _, err = a.resolve(pathOf("nope", "default/web"))
	require.ErrorContains(t, err, `unknown cluster "nope"`)

	f, plain, err := a.factoryFor(pathOf(cB, "default/web"))
	require.NoError(t, err)
	assert.Same(t, sb.Factory(), f)
	assert.Equal(t, "default/web", plain)

	c, plain, err := a.connFor(pathOf(cB, "default/web"))
	require.NoError(t, err)
	assert.Same(t, sb.Conn(), c)
	assert.Equal(t, "default/web", plain)

	f, _, err = a.factoryFor("default/web")
	require.NoError(t, err)
	assert.Same(t, sa.Factory(), f)
}

func TestResolveSessionWithoutConnection(t *testing.T) {
	e := newFleetApp(t, true, cA, cB)
	e.clusters[cB].SetReachable(false)
	e.dial(t)

	sb, ok := e.app.fleet.Get(cB)
	require.True(t, ok)
	require.Nil(t, sb.Conn())

	_, _, err := e.app.resolve(pathOf(cB, "default/web"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), cB)
	_, _, err = e.app.factoryFor(pathOf(cB, "default/web"))
	require.Error(t, err)
	_, _, err = e.app.connFor(pathOf(cB, "default/web"))
	require.Error(t, err)

	s, _, err := e.app.resolve("default/web")
	require.NoError(t, err)
	assert.Equal(t, cA, string(s.Name()))
}

func TestDeleteRoutesToRowCluster(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)

	errs := b.deleteRows([]string{pathOf(cB, "default/web")}, nil, dao.DefaultGrace)
	assert.Empty(t, errs)
	assert.Equal(t, 1, count(e.b, http.MethodDelete, "/pods/web"))
	assert.Equal(t, 0, count(e.a, http.MethodDelete, ""))
	_, ok := e.a.Get(podGVR, "default", "web")
	assert.True(t, ok, "alpha keeps its pod")
	_, ok = e.b.Get(podGVR, "default", "web")
	assert.False(t, ok)
}

func TestBulkDeletePerCluster(t *testing.T) {
	t.Run("both", func(t *testing.T) {
		e := newRouteEnv(t)
		b := e.browser(t, client.PodGVR)

		sel := []string{pathOf(cA, "default/web"), pathOf(cB, "default/web")}
		assert.Empty(t, b.deleteRows(sel, nil, dao.DefaultGrace))
		assert.Equal(t, 1, count(e.a, http.MethodDelete, "/pods/web"))
		assert.Equal(t, 1, count(e.b, http.MethodDelete, "/pods/web"))
	})

	t.Run("one-fails", func(t *testing.T) {
		e := newRouteEnv(t)
		b := e.browser(t, client.PodGVR)

		sel := []string{pathOf(cA, "default/web"), pathOf(cB, "default/ghost")}
		errs := b.deleteRows(sel, nil, dao.DefaultGrace)
		require.Len(t, errs, 1)
		assert.Contains(t, errs[0].Error(), "ghost@"+cB)
		assert.Equal(t, 1, count(e.a, http.MethodDelete, "/pods/web"), "alpha still deleted")
		_, ok := e.a.Get(podGVR, "default", "web")
		assert.False(t, ok)
		assert.Equal(t, 1, count(e.b, http.MethodDelete, "/pods/ghost"))
		assert.Equal(t, 0, count(e.a, http.MethodDelete, "ghost"))
		assert.Equal(t, 0, count(e.b, http.MethodDelete, "/pods/web"))
	})
}

func TestScaleAndRestartRouteToRowCluster(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.DpGVR)
	ref, err := e.app.mutate("scale", pathOf(cB, "default/api"))
	require.NoError(t, err)
	assert.Equal(t, "default/api", ref.Path)
	assert.Equal(t, cB, ref.Cluster)

	ctx := t.Context()
	sx := NewScaleExtender(b).(*ScaleExtender)
	require.NoError(t, sx.scale(ctx, &ref, 3))
	assert.Equal(t, 1, count(e.b, http.MethodPut, "deployments/api/scale"))
	assert.Zero(t, count(e.a, http.MethodGet, "deployments/api/scale"))

	rx := NewRestartExtender(b).(*RestartExtender)
	require.NoError(t, rx.restartRollout(ctx, &ref, &metav1.PatchOptions{}))
	assert.Equal(t, 1, count(e.b, http.MethodPatch, "deployments/api"))
	assert.Zero(t, count(e.a, http.MethodPatch, ""))
	assert.Zero(t, count(e.a, http.MethodPut, ""))
	assert.Equal(t, 1, count(e.b, http.MethodPut, ""), "only the scale update")
}

func TestDescribeAndYAMLReadFromRowCluster(t *testing.T) {
	e := newRouteEnv(t)

	for _, name := range []string{cA, cB} {
		t.Run(name, func(t *testing.T) {
			path := pathOf(name, "default/api")
			v := NewLiveView(e.app, "YAML", model.NewYAML(client.DpGVR, path))
			require.NoError(t, v.model.Refresh(v.defaultCtx()))
			assert.Contains(t, strings.Join(v.model.Peek(), "\n"), "cluster: "+name)

			d := NewLiveView(e.app, "Describe", model.NewDescribe(client.DpGVR, path))
			require.NoError(t, d.model.Refresh(d.defaultCtx()))
			assert.Contains(t, strings.Join(d.model.Peek(), "\n"), "cluster="+name)
		})
	}
	// Reading beta's rows never reaches alpha with beta's path.
	v := NewLiveView(e.app, "YAML", model.NewYAML(client.DpGVR, pathOf(cB, "default/api")))
	before := count(e.a, http.MethodGet, "deployments/api")
	require.NoError(t, v.model.Refresh(v.defaultCtx()))
	assert.Equal(t, before, count(e.a, http.MethodGet, "deployments/api"))
}

func TestExecArgsUseRowContext(t *testing.T) {
	e := newRouteEnv(t)
	a := e.app

	ctxOf := func(args []string) string {
		for i, s := range args {
			if s == "--context" && i+1 < len(args) {
				return args[i+1]
			}
		}

		return ""
	}

	for _, u := range []struct {
		name, path, want string
	}{
		{"unqualified", "default/web", cA},
		{"current context", pathOf(cA, "default/web"), cA},
		{"other", pathOf(cB, "default/web"), cB},
	} {
		t.Run(u.name, func(t *testing.T) {
			ref, err := a.ref(u.path)
			require.NoError(t, err)

			sh := shellOptsFor(&ref, "c", "linux")
			assert.Equal(t, u.want, ctxOf(kubectlArgs(a, sh)))
			assert.Equal(t, "default/web", ref.Path)
			assert.Contains(t, sh.args, "web")
			assert.NotContains(t, strings.Join(sh.args, " "), "@")
			at := attachOptsFor(&ref, "c")
			assert.Equal(t, u.want, ctxOf(kubectlArgs(a, at)))

			ed, err := editOpts(&ref, client.PodGVR)
			require.NoError(t, err)
			args := kubectlArgs(a, &ed.shellOpts)
			assert.Equal(t, u.want, ctxOf(args))
			assert.Equal(t, 1, strings.Count(strings.Join(args, " "), "--context"))
		})
	}

	// A context given by flags must not win over the row's.
	flagged := &shellOpts{context: cB, args: []string{"exec", "--context", cA, "-n", "x"}}
	assert.Equal(t, cB, ctxOf(kubectlArgs(a, flagged)))
	// Without a row context the flags of the command line stay as they were.
	assert.Equal(t, cA, ctxOf(kubectlArgs(a, &shellOpts{args: []string{"exec"}})))
}

func TestPluginEnvIsTheRows(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	selectPath(t, b, pathOf(cB, "default/web"))

	env, err := b.GetTable().defaultEnv()
	require.NoError(t, err)
	assert.Equal(t, cB, env["CONTEXT"])
	assert.Equal(t, "web", env["NAME"])
	assert.Equal(t, "default", env["NAMESPACE"])
	assert.NotEqual(t, cA, env["CONTEXT"])
	cfgB, err := e.app.rowConfig(pathOf(cB, "default/web"))
	require.NoError(t, err)
	wantCl, err := cfgB.CurrentClusterName()
	require.NoError(t, err)
	assert.Equal(t, wantCl, env["CLUSTER"])
	cfgA, err := e.app.rowConfig("default/web")
	require.NoError(t, err)
	prim, err := cfgA.CurrentClusterName()
	require.NoError(t, err)
	assert.NotEqual(t, prim, env["CLUSTER"])

	// Columns are read by name, whatever the position of the cluster column.
	assert.Equal(t, "web", env["COL-NAME"])
	assert.Equal(t, "Running", env["COL-STATUS"])
	assert.Equal(t, cB, env["COL-"+model1.ClusterColName])
}

func TestLogsBoundToRowCluster(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	lx := NewLogsExtender(b, nil).(*LogsExtender)

	lv, err := lx.newLog(pathOf(cB, "default/web"), false)
	require.NoError(t, err)
	lv.app = e.app
	sb, _ := e.app.fleet.Get(cB)
	assert.Equal(t, cB, lv.cluster)
	f, err := lv.factory()
	require.NoError(t, err)
	assert.Same(t, sb.Factory(), f)
	assert.Equal(t, "default/web", lv.model.LogOptions().Path)

	lv, err = lx.newLog("default/web", false)
	require.NoError(t, err)
	lv.app = e.app
	sa, _ := e.app.fleet.Get(cA)
	f, err = lv.factory()
	require.NoError(t, err)
	assert.Same(t, sa.Factory(), f)
}

func TestDrillDownIsPinned(t *testing.T) {
	e := newRouteEnv(t)
	sel := labels.SelectorFromSet(map[string]string{"app": "api"})

	v := podsViewFor(e.app, pathOf(cB, "default/api"), sel, "")
	require.NoError(t, v.Init(e.ctx()))
	v.Start()
	defer v.Stop()

	// Restricting the merged table to the pin is up to the model: the view only
	// has to ask for it.
	ctx := v.GetTable().GetContext()
	assert.Equal(t, cB, ctx.Value(internal.KeyClusterPin))
	assert.NotNil(t, ctx.Value(internal.KeyFleet))
	assert.Equal(t, "default/api", ctx.Value(internal.KeyPath))
	sb, _ := e.app.fleet.Get(cB)
	assert.Same(t, sb.Factory(), ctx.Value(internal.KeyFactory))
}

func TestFleetCtxOnlyInFleet(t *testing.T) {
	e := newRouteEnv(t)
	assert.NotNil(t, e.app.fleetCtx(context.Background()).Value(internal.KeyFleet))

	single := newFleetApp(t, false, "solo")
	assert.False(t, single.app.isFleet())
	assert.Nil(t, single.app.fleetCtx(context.Background()).Value(internal.KeyFleet))
}

func TestPortForwardKeysRouteToTheRowCluster(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	px := NewPortForwardExtender(b).(*PortForwardExtender)
	evt := tcell.NewEventKey(tcell.KeyRune, 'f', tcell.ModNone)

	// Only beta forwards default/web: alpha's pod of that name has none to show.
	sessionOf(t, e, cB).Factory().AddForwarder(&holdingForward{
		id: dao.PortForwardID("default/web", "c", "9090:80"), portMap: "9090:80", addr: "127.0.0.1",
	})
	selectPath(t, b, pathOf(cA, "default/web"))
	assert.Nil(t, px.showPFCmd(evt))
	eventually(t, "no forward on alpha", func() bool { return e.flashed("no port-forward defined") })

	// A row of a cluster that is down is refused by name, whichever key.
	selectPath(t, b, pathOf(cB, "default/web"))
	e.failCluster(t, e.b)
	before := len(e.b.Requests())
	assert.Nil(t, px.portFwdCmd(evt))
	assert.Nil(t, px.showPFCmd(evt))
	eventually(t, "refusals", func() bool { return len(e.flashes.matching(`cluster "beta" is unreachable`)) >= 2 })
	assert.Len(t, e.b.Requests(), before)
	assert.Zero(t, count(e.a, http.MethodPost, "/portforward"))
}

func TestCurrentOnlyDecision(t *testing.T) {
	e := newRouteEnv(t)
	a := e.app

	assert.True(t, a.currentOnly("x", "default/web", pathOf(cA, "default/web")))
	assert.False(t, a.currentOnly("x", "default/web", pathOf(cB, "default/web")))
	assert.False(t, a.isCurrentPath(pathOf(cB, "default/web")))
	assert.True(t, a.isCurrentPath("default/web"))
	eventually(t, "flash", func() bool { return len(e.flashes.matching("x is not supported across clusters yet")) == 1 })
}

func TestReadOnlyPerContext(t *testing.T) {
	t.Run("one-cluster-read-only", func(t *testing.T) {
		e := newRouteEnv(t)
		e.setContextRO(t, cB, true)
		b := e.browser(t, client.PodGVR)

		errs := b.deleteRows([]string{pathOf(cB, "default/web")}, nil, dao.DefaultGrace)
		require.Len(t, errs, 1)
		assert.Contains(t, errs[0].Error(), "read-only")
		assert.Zero(t, count(e.b, http.MethodDelete, ""))

		assert.Empty(t, b.deleteRows([]string{pathOf(cA, "default/web")}, nil, dao.DefaultGrace))
		assert.Equal(t, 1, count(e.a, http.MethodDelete, "/pods/web"))
		assert.Zero(t, count(e.b, http.MethodDelete, ""))

		_, err := e.app.mutate("edit", pathOf(cB, "default/web"))
		require.ErrorContains(t, err, "read-only")
		_, err = e.app.mutate("edit", "default/web")
		require.NoError(t, err)
		require.ErrorContains(t, e.app.dangerousErr("plugin", pathOf(cB, "default/web")), "read-only")
		require.NoError(t, e.app.dangerousErr("plugin", pathOf(cA, "default/web")))
	})

	t.Run("cli-readonly-refuses-both", func(t *testing.T) {
		e := newRouteEnv(t)
		ro := true
		e.app.Config.K9s.Override(&config.Flags{ReadOnly: &ro})
		b := e.browser(t, client.PodGVR)

		errs := b.deleteRows([]string{pathOf(cA, "default/web"), pathOf(cB, "default/web")}, nil, dao.DefaultGrace)
		assert.Len(t, errs, 2)
		assert.Zero(t, count(e.a, http.MethodDelete, ""))
		assert.Zero(t, count(e.b, http.MethodDelete, ""))
	})

	t.Run("cli-write-beats-context", func(t *testing.T) {
		e := newRouteEnv(t)
		e.setContextRO(t, cB, true)
		w := true
		e.app.Config.K9s.Override(&config.Flags{Write: &w})
		_, err := e.app.mutate("edit", pathOf(cB, "default/web"))
		require.NoError(t, err)
	})
}

func TestTitleTallyAndFaultFlash(t *testing.T) {
	e := newRouteEnv(t)
	b := NewBrowser(widgetGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))
	b.GetModel().SetRefreshRate(40 * time.Millisecond)
	// As Start does, listen before the first refresh.
	b.GetModel().AddListener(b)
	ctx := b.prepareContext()

	require.NoError(t, b.GetModel().Refresh(ctx))
	ok2, total := b.FleetTally()
	assert.Equal(t, 2, ok2)
	assert.Equal(t, 2, total)
	b.UpdateTitle()
	assert.Contains(t, b.GetTitle(), "live · 2/2")
	assert.Empty(t, e.flashes.matching("Cluster "))

	// The health checker owns the outage: the table says nothing of its own.
	e.b.SetReachable(false)
	e.app.checkFleet(t.Context())
	eventually(t, "beta fails", func() bool {
		_ = b.GetModel().Refresh(ctx)
		ok, _ := b.FleetTally()

		return ok == 1
	})
	// Stale rows expire, and the cluster fails in the table too: it is stale
	// while its last rows are held, and offline once they are let go.
	eventually(t, "beta's rows expire", func() bool {
		time.Sleep(60 * time.Millisecond)
		_ = b.GetModel().Refresh(ctx)
		e.app.checkFleet(t.Context())
		b.UpdateTitle()

		return strings.Contains(b.GetTitle(), "1/2 · 1 offline")
	})
	ff := e.flashes.matching(cB)
	require.Len(t, ff, 1, "one warning for one outage: %v", ff)
	assert.Equal(t, model.FlashWarn, ff[0].level)
	assert.Equal(t, "Cluster "+cB+" is unreachable", ff[0].text)

	// Back up: the health checker tells so, once, and the tally is healthy again.
	e.b.SetReachable(true)
	e.app.checkFleet(t.Context())
	eventually(t, "beta back", func() bool {
		_ = b.GetModel().Refresh(ctx)
		ok, _ := b.FleetTally()

		return ok == 2
	})
	_ = b.GetModel().Refresh(ctx)
	ff = e.flashes.matching(cB)
	require.Len(t, ff, 2, "%v", ff)
	assert.Equal(t, flashed{model.FlashInfo, "Cluster " + cB + " is back"}, ff[1])
}

func TestNamespaceOnOneClusterOnly(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)

	assert.True(t, e.app.isValidNS("only-a"))
	assert.False(t, e.app.isValidNS("nowhere"))
	require.NoError(t, e.app.canListAnywhere("only-a", client.PodGVR))
	require.NoError(t, e.app.switchNS("only-a"))
	b.setNamespace("only-a")

	ctx := b.prepareContext()
	eventually(t, "alpha rows", func() bool {
		return b.GetModel().Refresh(ctx) == nil && b.GetModel().Peek().RowCount() == 1
	})
	assert.Equal(t, []string{pathOf(cA, "only-a/solo")}, rowIDs(b))
	assert.Empty(t, e.flashes.matching("rror"))
}

func TestCurrentContextUnreachableAtStartup(t *testing.T) {
	e := newFleetApp(t, true, cA, cB)
	a := e.app
	e.clusters[cA].SetReachable(false)
	a.Conn().CheckConnectivity()
	require.False(t, a.Conn().ConnectionOK())

	a.initFleet()
	s := a.currentSession()
	require.NotNil(t, s)
	assert.Equal(t, fleet.Failed, s.Health())
	assert.Equal(t, cA, string(a.currentSession().Name()))

	_, _, err := a.resolve("default/web")
	require.ErrorContains(t, err, "unreachable")
	_, err = a.mutate("delete", "default/web")
	require.Error(t, err)

	// The others join and the current context stays what it was configured to be.
	e.dial(t)
	require.Len(t, a.fleet.Sessions(), 2)
	assert.Equal(t, cA, string(a.currentSession().Name()))
	_, _, err = a.resolve("default/web")
	require.ErrorContains(t, err, "unreachable")
	_, _, err = a.resolve(pathOf(cB, "default/web"))
	require.NoError(t, err)

	e.clusters[cA].SetReachable(true)
	require.NoError(t, a.refreshCluster(t.Context()))
	assert.Equal(t, fleet.Ready, s.Health())
	assert.Equal(t, cA, string(a.currentSession().Name()))
	_, _, err = a.resolve("default/web")
	require.NoError(t, err)
	a.wg.Wait()
	assert.Equal(t, []string{"pod-" + cA}, podsOf(t, a.factory, "default"))
}

func TestSingleClusterRegression(t *testing.T) {
	e := newFleetApp(t, false, cA)
	a := e.app
	e.clusters[cA].Add(fullPod("default", "pod-"+cA, nil))
	require.NoError(t, a.resMeta().LoadResources(a.factory))
	require.NoError(t, a.Config.SetActiveNamespace("default"))

	assert.False(t, a.isFleet())
	assert.Nil(t, a.fleetCtx(context.Background()).Value(internal.KeyFleet))

	b := NewBrowser(client.PodGVR).(*Browser)
	require.NoError(t, b.Init(context.WithValue(context.Background(), internal.KeyApp, a)))
	ctx := b.prepareContext()
	assert.Nil(t, ctx.Value(internal.KeyFleet))
	assert.Nil(t, ctx.Value(internal.KeyClusterPin))
	eventually(t, "rows", func() bool {
		return b.GetModel().Refresh(ctx) == nil && b.GetModel().Peek().RowCount() == 1
	})
	md := b.GetModel().Peek()
	b.UpdateUI(b.Update(md, false), md)

	assert.Equal(t, []string{"default/pod-" + cA}, rowIDs(b))
	selectPath(t, b, "default/pod-"+cA)
	assert.Equal(t, "default/pod-"+cA, b.GetSelectedItem())
	_, total := b.FleetTally()
	assert.Zero(t, total)
	b.UpdateTitle()
	assert.NotContains(t, b.GetTitle(), "⎈")

	// Selected rows give a plain path to every handler.
	ref, err := a.ref(b.GetSelectedItem())
	require.NoError(t, err)
	assert.Empty(t, ref.Cluster)
	assert.Equal(t, "default/pod-"+cA, ref.Path)
}

func TestNamespaceDecorateByHeader(t *testing.T) {
	e := newRouteEnv(t)
	n := NewNamespace(client.NsGVR).(*Namespace)
	require.NoError(t, n.Init(e.ctx()))

	td := model1.NewTableDataWithRows(
		client.NsGVR,
		model1.Header{
			model1.HeaderColumn{Name: model1.ClusterColName},
			model1.HeaderColumn{Name: "NAME"},
			model1.HeaderColumn{Name: "STATUS"},
			model1.HeaderColumn{Name: "AGE"},
		},
		model1.NewRowEventsWithEvts(
			model1.RowEvent{Row: model1.Row{ID: pathOf(cA, "default"), Cluster: cA, Fields: model1.Fields{cA, "default", "Active", "1d"}}},
			model1.RowEvent{Row: model1.Row{ID: pathOf(cB, "default"), Cluster: cB, Fields: model1.Fields{cB, "default", "Active", "1d"}}},
		),
	)
	n.decorate(td)

	re, ok := td.FindRow(client.NamespaceAll)
	require.True(t, ok, "the all pseudo row is added")
	assert.Len(t, re.Row.Fields, 4, "sized to the header")
	assert.Equal(t, client.NamespaceAll, re.Row.Fields[1])
	assert.Equal(t, "Active", re.Row.Fields[2])
	for _, id := range []string{pathOf(cA, "default"), pathOf(cB, "default")} {
		re, ok := td.FindRow(id)
		require.True(t, ok)
		assert.Contains(t, re.Row.Fields[1], "default", "marks land in the NAME cell")
		assert.Contains(t, re.Row.Fields[1], favNSIndicator)
		assert.NotContains(t, re.Row.Fields[0], favNSIndicator, "not in the CLUSTER cell")
	}
}

func TestPinnedTableQualifiesPaths(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)

	b.SetInstance(pathOf(cB, "default/web"))
	assert.Equal(t, cB, b.Pin(), "an instance of another cluster pins the view")

	tbl := b.GetTable()
	assert.Equal(t, pathOf(cB, "default/web"), tbl.qualify("default/web"))
	assert.Equal(t, pathOf(cA, "default/web"), tbl.qualify(pathOf(cA, "default/web")), "qualified paths are kept")
	assert.Empty(t, tbl.qualify(""))

	tbl.Path = "default/web"
	assert.Equal(t, pathOf(cB, "default/web"), tbl.QualifiedPath())

	// What is not a resource of the cluster, such as a container name, is left alone.
	tbl.setPin(cB, false)
	assert.Equal(t, "app", tbl.qualify("app"))
}

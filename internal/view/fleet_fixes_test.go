// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// failCluster takes a cluster down until the fleet gives up on it.
func (r *routeEnv) failCluster(t *testing.T, c *fakecluster.Cluster, name string) {
	t.Helper()

	c.SetReachable(false)
	for range int(r.app.Config.K9s.MaxConnRetry) + 2 {
		r.app.checkFleet(t.Context())
	}
	s, ok := r.app.fleet.Get(fleet.ClusterName(name))
	require.True(t, ok)
	require.Equal(t, fleet.Failed, s.Health())
}

// browserOf unwraps the browser of a view, whatever extends it.
func browserOf(t *testing.T, v ResourceViewer) *Browser {
	t.Helper()

	for {
		if b, ok := v.(*Browser); ok {
			return b
		}
		f := reflect.ValueOf(v).Elem().FieldByName("ResourceViewer")
		if !f.IsValid() {
			t.Fatalf("no browser in %T", v)
		}
		v = f.Interface().(ResourceViewer)
	}
}

// containersOf returns the containers of default/web of a cluster, as the pod
// view shows them: rows are bare container names and the view is pinned.
func (r *routeEnv) containersOf(t *testing.T, cluster string) *Browser {
	t.Helper()

	co := NewContainer(client.CoGVR)
	co.SetContextFn(pinned(cluster, podCtx(r.app, "default/web", "")))
	require.NoError(t, co.Init(r.ctx()))
	b := browserOf(t, co)
	loadRows(t, b, 1)
	selectPath(t, b, "c")

	return b
}

func (r *routeEnv) flashed(sub string) bool {
	return len(r.flashes.matching(sub)) > 0
}

func sameEnv(t *testing.T, want *client.Config, got Env) {
	t.Helper()

	for k, v := range k8sEnv(want) {
		assert.Equal(t, v, got[k], k)
	}
}

func TestPluginRefusedWhenRowClusterIsDown(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	selectPath(t, b, pathOf(cB, "default/web"))
	e.failCluster(t, e.b, cB)
	// The row is still on screen, as stale as it gets.
	require.Equal(t, pathOf(cB, "default/web"), b.GetSelectedItem())

	_, err := b.GetTable().defaultEnv()
	require.ErrorContains(t, err, `cluster "beta" is unreachable`)
	_, err = e.app.rowConfig(pathOf(cB, "default/web"))
	require.Error(t, err)

	marker := filepath.Join(t.TempDir(), "ran")
	p := &config.Plugin{
		Description: "touch",
		Command:     "touch",
		Args:        []string{marker, "$CONTEXT", "$NAME"},
	}
	assert.Nil(t, pluginAction(b, p)(tcell.NewEventKey(tcell.KeyRune, 'x', tcell.ModNone)))
	eventually(t, "refusal", func() bool { return e.flashed(`plugin refused: cluster "beta" is unreachable`) })
	assert.NoFileExists(t, marker)

	// With inputs to ask for, the user is not even bothered.
	p.Inputs = []config.PluginInput{{Name: "x", Type: "string"}}
	assert.Nil(t, pluginAction(b, p)(tcell.NewEventKey(tcell.KeyRune, 'x', tcell.ModNone)))
	assert.False(t, e.app.Content.IsTopDialog())

	// A row of the healthy primary still gets its own environment.
	selectPath(t, b, pathOf(cA, "default/web"))
	env, err := b.GetTable().defaultEnv()
	require.NoError(t, err)
	assert.Equal(t, cA, env["CONTEXT"])
}

func TestHotkeyRefusedWhenRowClusterIsDown(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	selectPath(t, b, pathOf(cB, "default/web"))
	e.failCluster(t, e.b, cB)

	path := e.app.Config.ContextHotkeysPath()
	require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
	require.NoError(t, os.WriteFile(path, []byte(`hotKeys:
  nodes:
    shortCut: F5
    description: nodes
    command: nodes
`), 0o600))
	hist := len(e.app.cmdHistory.List())

	aa := ui.NewKeyActions()
	require.NoError(t, hotKeyActions(b, aa))
	a, ok := aa.Get(tcell.KeyF5)
	require.True(t, ok)
	a.Action(nil)
	eventually(t, "refusal", func() bool { return e.flashed(`hotkey refused: cluster "beta" is unreachable`) })
	assert.Len(t, e.app.cmdHistory.List(), hist, "nothing was run")
}

func TestPluginEnvIsEntirelyTheRows(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	selectPath(t, b, pathOf(cB, "default/web"))

	env, err := b.GetTable().defaultEnv()
	require.NoError(t, err)
	cfgB, err := e.app.rowConfig(pathOf(cB, "default/web"))
	require.NoError(t, err)
	sameEnv(t, cfgB, env)
	assert.Equal(t, "web", env["NAME"])
	assert.Equal(t, cB, env["CONTEXT"])
	assert.Contains(t, env["CLUSTER"], cB)
}

func TestRowConfigFailsVisibly(t *testing.T) {
	e := newRouteEnv(t)

	_, err := e.app.rowConfig(pathOf("nowhere", "default/web"))
	require.ErrorContains(t, err, `unknown cluster "nowhere"`)
	cfg, err := e.app.rowConfig("default/web")
	require.NoError(t, err)
	assert.NotNil(t, cfg)
}

func TestDangerousPluginChecksTheRowsCluster(t *testing.T) {
	e := newRouteEnv(t)
	e.setContextRO(t, cA, false)
	e.setContextRO(t, cB, true)
	b := e.containersOf(t, cB)

	// The row is a bare container name: it is of the cluster of the view.
	tbl := b.GetTable()
	assert.Equal(t, "c", tbl.GetSelectedItem())
	assert.Equal(t, cB, tbl.RowCluster("c"))
	assert.Equal(t, pathOf(cB, "c"), tbl.RowPath("c"))
	assert.Equal(t, pathOf(cA, "c"), tbl.RowPath(pathOf(cA, "c")))
	assert.Equal(t, cA, tbl.RowCluster(pathOf(cA, "c")))
	assert.Empty(t, tbl.RowPath(""))
	require.NoError(t, e.app.dangerousErr("plugin", "c"), "an unqualified path is the primary's")
	require.ErrorContains(t, e.app.dangerousErr("plugin", tbl.RowPath("c")), "read-only")

	marker := filepath.Join(t.TempDir(), "ran")
	p := &config.Plugin{
		Description: "danger",
		Command:     "touch",
		Args:        []string{marker},
		Dangerous:   true,
	}
	assert.Nil(t, pluginAction(b, p)(tcell.NewEventKey(tcell.KeyRune, 'x', tcell.ModNone)))
	eventually(t, "refusal", func() bool { return e.flashed("read-only") })
	assert.NoFileExists(t, marker)
}

func TestEnvOfPinnedMetaRowsIsThePins(t *testing.T) {
	e := newRouteEnv(t)
	cfgB, err := e.app.rowConfig(pathOf(cB, "default/web"))
	require.NoError(t, err)

	t.Run("container", func(t *testing.T) {
		b := e.containersOf(t, cB)
		env, err := b.GetTable().defaultEnv()
		require.NoError(t, err)
		sameEnv(t, cfgB, env)
		assert.Equal(t, cB, env["CONTEXT"])

		env, err = b.EnvFn()()
		require.NoError(t, err)
		sameEnv(t, cfgB, env)
		assert.Equal(t, "web", env["POD"])
		assert.Equal(t, "default", env["NAMESPACE"])
	})

	for name, gvr := range map[string]*client.GVR{"rbac": client.RbacGVR, "reference": client.RefGVR} {
		t.Run(name, func(t *testing.T) {
			var v ResourceViewer
			if gvr == client.RbacGVR {
				v = NewRbac(gvr)
			} else {
				v = NewReference(gvr)
			}
			require.NoError(t, v.Init(e.ctx()))
			b := browserOf(t, v)
			b.pinTo(cB)

			assert.Equal(t, cB, b.GetTable().RowCluster("cluster-admin"))
			env, err := b.GetTable().defaultEnv()
			require.NoError(t, err)
			sameEnv(t, cfgB, env)
			assert.Equal(t, cB, env["CONTEXT"])
		})
	}
}

func TestDefaultEnvOfPinToLostClusterFails(t *testing.T) {
	e := newRouteEnv(t)
	v := NewReference(client.RefGVR)
	require.NoError(t, v.Init(e.ctx()))
	b := browserOf(t, v)
	b.pinTo("gone")

	_, err := b.GetTable().defaultEnv()
	require.ErrorContains(t, err, `unknown cluster "gone"`)
}

// mark marks the rows of paths, leaving the last one selected.
func mark(t *testing.T, b *Browser, paths ...string) {
	t.Helper()

	for _, p := range paths {
		selectPath(t, b, p)
		b.GetTable().ToggleMark()
	}
}

// marked returns what an action would act on, as the table hands it out.
func marked(b *Browser) []string { return b.GetTable().GetSelectedItems() }

func TestMarksSurviveFilterAndRefresh(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	pa, pb := pathOf(cA, "default/web"), pathOf(cB, "default/web")
	mark(t, b, pa, pb)
	assert.ElementsMatch(t, []string{pa, pb}, marked(b))

	// A plain refresh of unchanged rows keeps the marks.
	loadRows(t, b, 2)
	assert.ElementsMatch(t, []string{pa, pb}, marked(b))

	// What the filter hides is still there, and still marked.
	b.CmdBuff().SetText(cA, "", false)
	md := b.GetModel().Peek()
	b.UpdateUI(b.Update(md, false), md)
	require.Equal(t, 2, b.GetRowCount(), "header and alpha's pod")
	assert.ElementsMatch(t, []string{pa, pb}, marked(b))
	assert.Equal(t, 1, b.countHiddenMarks([]string{pa, pb}))

	b.CmdBuff().SetText("", "", false)
	md = b.GetModel().Peek()
	b.UpdateUI(b.Update(md, false), md)
	assert.ElementsMatch(t, []string{pa, pb}, marked(b))
}

func TestMarksOfVanishedRowsArePruned(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	pa, pb := pathOf(cA, "default/web"), pathOf(cB, "default/web")
	mark(t, b, pa, pb)
	require.ElementsMatch(t, []string{pa, pb}, marked(b))

	// The data loses beta's pod; the screen is not repainted yet.
	e.b.Delete(podGVR, "default", "web")
	ctx := b.prepareContext()
	eventually(t, "pod gone", func() bool {
		return b.GetModel().Refresh(ctx) == nil && b.GetModel().Peek().RowCount() == 1
	})
	// What the bulk actions ask for, and count in their dialogs, is what exists.
	assert.Equal(t, []string{pa}, marked(b))

	// The repaint prunes as well.
	md := b.GetModel().Peek()
	b.UpdateUI(b.Update(md, false), md)
	assert.Equal(t, []string{pa}, marked(b))
	selectPath(t, b, pa)
	b.GetTable().ToggleMark()
	assert.Equal(t, []string{pa}, marked(b), "the one selected row")
}

func TestMarksOfAClusterThatLeavesDoNotComeBack(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	pa, pb := pathOf(cA, "default/web"), pathOf(cB, "default/web")
	mark(t, b, pb, pa)

	e.app.fleet.Remove(cB)
	ctx := b.prepareContext()
	eventually(t, "single cluster rows", func() bool {
		return b.GetModel().Refresh(ctx) == nil && slices.Equal(rowIDs(b), []string{"default/web"})
	})
	md := b.GetModel().Peek()
	b.UpdateUI(b.Update(md, false), md)
	assert.NotContains(t, marked(b), pb)
	assert.NotContains(t, marked(b), pa, "qualified marks do not name rows that are not qualified any more")
	assert.Len(t, marked(b), 1, "only the selected row")
}

func TestFleetChangeClearsMarks(t *testing.T) {
	e := newRouteEnv(t)
	b := e.browser(t, client.PodGVR)
	pa, pb := pathOf(cA, "default/web"), pathOf(cB, "default/web")
	mark(t, b, pa, pb)
	require.Len(t, marked(b), 2)

	e.app.Content.Push(b)
	e.app.restartTopView()
	defer b.Stop()
	assert.Len(t, marked(b), 1, "no marks: the selected row only")
}

func TestUnmarkOnlyWhatWasDeleted(t *testing.T) {
	e := newRouteEnv(t)
	e.setContextRO(t, cB, true)
	b := e.browser(t, client.PodGVR)
	pa, pb := pathOf(cA, "default/web"), pathOf(cB, "default/web")
	mark(t, b, pa, pb)

	errs := b.deleteRows(marked(b), nil, dao.DefaultGrace)
	require.Len(t, errs, 1)
	assert.Equal(t, []string{pb}, marked(b), "beta's pod failed: it stays marked")
}

// pinnedPods returns the pods view of the deployment of a cluster.
func (r *routeEnv) pinnedPods(t *testing.T, cluster string) *Browser {
	t.Helper()

	sel := labels.SelectorFromSet(map[string]string{"app": "api"})
	v := podsViewFor(r.app, pathOf(cluster, "default/api"), sel, "")
	require.NoError(t, v.Init(r.ctx()))
	b := browserOf(t, v)
	loadRows(t, b, 1)

	return b
}

func TestPinnedViewOfAClusterThatLeftShowsNothing(t *testing.T) {
	e := newRouteEnv(t)
	b := e.pinnedPods(t, cB)
	require.Equal(t, cB, b.Pin())
	require.Equal(t, []string{pathOf(cB, "default/web")}, rowIDs(b))

	e.app.fleet.Remove(cB)
	before := len(e.a.Requests())
	ctx := b.prepareContext()
	assert.Nil(t, ctx.Value(internal.KeyFactory))
	err := b.GetModel().Refresh(ctx)
	require.EqualError(t, err, `cluster "beta" is not available`)
	assert.Zero(t, b.GetModel().RowCount())
	assert.Empty(t, rowIDs(b))
	assert.Len(t, e.a.Requests(), before, "nothing was asked of the primary")

	// Starting the view shows the same, and nothing of the cluster is left on screen.
	b.Start()
	defer b.Stop()
	assert.Equal(t, 0, b.GetRowCount())
}

func TestSessionFactoryFailsForMissingClusters(t *testing.T) {
	e := newRouteEnv(t)

	f, err := e.app.sessionFactory("")
	require.NoError(t, err)
	assert.Same(t, e.app.factory, f)
	sb, _ := e.app.fleet.Get(cB)
	f, err = e.app.sessionFactory(cB)
	require.NoError(t, err)
	assert.Same(t, sb.Factory(), f)
	_, err = e.app.sessionFactory("nowhere")
	require.EqualError(t, err, `cluster "nowhere" is not available`)

	lv := &Log{app: e.app, cluster: "nowhere"}
	_, err = lv.factory()
	require.Error(t, err)
}

// gadgetsOnBeta declares a custom resource that beta alone knows.
func gadgetsOnBeta(name string, c *fakecluster.Cluster) {
	if name == cB {
		c.AddCRD("example.org", "v1", "gadgets", "Gadget", true)
	}
}

func TestCommandResolvesCRDOfAnyReadyCluster(t *testing.T) {
	e := newRouteEnv(t, gadgetsOnBeta)
	require.NoError(t, e.app.command.Init(e.app.Config.ContextAliasesPath()))

	gadgets := client.NewGVR("example.org/v1/gadgets")
	_, err := e.app.resMeta().MetaFor(gadgets)
	require.Error(t, err, "the primary does not know them")

	gvr, mv, _, err := e.app.command.viewMetaFor(cmd.NewInterpreter("gadgets"))
	require.NoError(t, err)
	assert.Equal(t, gadgets, gvr)
	assert.NotNil(t, mv)
	_, _, _, err = e.app.command.viewMetaFor(cmd.NewInterpreter("nonesuch"))
	require.ErrorContains(t, err, "command not found")

	ns, err := e.app.isNamespaced(gadgets)
	require.NoError(t, err)
	assert.True(t, ns)

	// The merged table lists beta only: alpha lacks the resource.
	require.NoError(t, e.app.command.run(cmd.NewInterpreter("gadgets"), "", true, true))
	top, ok := e.app.Content.Top().(ResourceViewer)
	require.True(t, ok)
	b := browserOf(t, top)
	defer b.Stop()
	assert.Equal(t, gadgets, b.GVR())
	assert.Empty(t, b.Pin())
}

func TestCRDDrillDownIsPinnedToTheRowsCluster(t *testing.T) {
	e := newRouteEnv(t, gadgetsOnBeta)
	require.NoError(t, e.app.command.Init(e.app.Config.ContextAliasesPath()))
	widgets := client.NewGVR("example.com/v1/widgets")

	t.Run("known to the primary too", func(t *testing.T) {
		(&CRD{}).showCRD(e.app, nil, client.CrdGVR, pathOf(cB, "widgets.example.com"))
		top, ok := e.app.Content.Top().(ResourceViewer)
		require.True(t, ok)
		b := browserOf(t, top)
		defer b.Stop()
		assert.Equal(t, widgets, b.GVR())
		assert.Equal(t, cB, b.Pin(), "beta's widgets, not everybody's")
	})

	t.Run("known to the cluster only", func(t *testing.T) {
		(&CRD{}).showCRD(e.app, nil, client.CrdGVR, pathOf(cB, "gadgets.example.org"))
		top, ok := e.app.Content.Top().(ResourceViewer)
		require.True(t, ok)
		b := browserOf(t, top)
		defer b.Stop()
		assert.Equal(t, client.NewGVR("example.org/v1/gadgets"), b.GVR())
		assert.Equal(t, cB, b.Pin())
	})

	t.Run("not on the cluster", func(t *testing.T) {
		before := e.app.Content.Top()
		(&CRD{}).showCRD(e.app, nil, client.CrdGVR, pathOf(cA, "gadgets.example.org"))
		assert.Equal(t, before, e.app.Content.Top())
		eventually(t, "flash", func() bool { return e.flashed("gadgets.example.org") })
	})
}

func TestOwnerJumpToCRDOnNonPrimaryCluster(t *testing.T) {
	e := newRouteEnv(t, gadgetsOnBeta)
	require.NoError(t, e.app.command.Init(e.app.Config.ContextAliasesPath()))

	b := e.browser(t, client.PodGVR)
	ext := NewOwnerExtender(b).(*OwnerExtender)
	require.NoError(t, ext.jumpOwner(cB, "default", ownerRef("example.org/v1", "Gadget", "g1")))
	top, ok := e.app.Content.Top().(ResourceViewer)
	require.True(t, ok)
	ob := browserOf(t, top)
	defer ob.Stop()
	assert.Equal(t, client.NewGVR("example.org/v1/gadgets"), ob.GVR())
	assert.Equal(t, cB, ob.Pin())

	require.ErrorContains(t, ext.jumpOwner("nowhere", "default", ownerRef("example.org/v1", "Gadget", "g1")), "not available")
}

func ownerRef(apiVersion, kind, name string) *metav1.OwnerReference {
	return &metav1.OwnerReference{APIVersion: apiVersion, Kind: kind, Name: name}
}

// savedContextFile returns what the context of the primary has on disk, once saved.
func savedContextFile(t *testing.T, e *routeEnv) []byte {
	t.Helper()

	require.NoError(t, e.app.Config.Save(true))
	ct, err := e.app.Conn().Config().GetContext(cA)
	require.NoError(t, err)
	bb, err := os.ReadFile(filepath.Join(config.AppContextsDir, data.SanitizeContextSubpath(ct.Cluster, cA), data.MainConfigFile))
	require.NoError(t, err)
	require.NotEmpty(t, bb, "the primary's context is saved")

	return bb
}

func TestDrillDownFromOtherClusterLeavesConfigAlone(t *testing.T) {
	e := newRouteEnv(t)
	oldCfg := config.AppConfigFile
	config.AppConfigFile = filepath.Join(t.TempDir(), "config.yaml")
	t.Cleanup(func() { config.AppConfigFile = oldCfg })
	// A namespace that only beta knows, with a deployment and its pod.
	dp := fakecluster.NewObject("apps/v1", "Deployment", "only-b", "api")
	require.NoError(t, unstructured.SetNestedStringMap(dp.Object, map[string]string{"app": "api"}, "spec", "selector", "matchLabels"))
	e.b.Add(dp, fakecluster.NewObject("v1", "Namespace", "", "only-b"), fullPod("only-b", "web", map[string]string{"app": "api"}))

	ns := e.app.Config.ActiveNamespace()
	favs := slices.Clone(e.app.Config.FavNamespaces())
	before := savedContextFile(t, e)

	sel := labels.SelectorFromSet(map[string]string{"app": "api"})
	showPods(e.app, pathOf(cB, "only-b/api"), sel, "")
	top, ok := e.app.Content.Top().(ResourceViewer)
	require.True(t, ok)
	b := browserOf(t, top)
	defer b.Stop()
	showReplicasets(e.app, pathOf(cB, "only-b/api"), sel, "")
	defer e.app.Content.Top().Stop()

	assert.Equal(t, "only-b", b.GetModel().GetNamespace(), "the view lists in the namespace of its row")
	assert.Equal(t, ns, e.app.Config.ActiveNamespace())
	assert.Equal(t, favs, e.app.Config.FavNamespaces())
	assert.Equal(t, string(before), string(savedContextFile(t, e)), "nothing of the drill down is saved")

	loadRows(t, b, 1)
	assert.Equal(t, cB, b.Pin())
	assert.Equal(t, []string{pathOf(cB, "only-b/web")}, rowIDs(b))

	// The user's own switch is theirs to make.
	require.NoError(t, e.app.switchNS("only-b"))
	assert.Equal(t, "only-b", e.app.Config.ActiveNamespace())
}

func TestPrimaryOnlyViewsNameTheirCluster(t *testing.T) {
	e := newRouteEnv(t)
	for name, gvr := range map[string]*client.GVR{"helm": client.HmGVR, "portforwards": client.PfGVR} {
		t.Run(name, func(t *testing.T) {
			var v ResourceViewer
			if gvr == client.HmGVR {
				v = NewHelmChart(gvr)
			} else {
				v = NewPortForward(gvr)
			}
			require.NoError(t, v.Init(e.ctx()))
			b := browserOf(t, v)
			b.UpdateTitle()
			assert.Contains(t, b.GetTitle(), "@"+cA)
			assert.Contains(t, b.GetTitle(), gvr.R())
		})
	}

	t.Run("aliased", func(t *testing.T) {
		sel := e.app.Config.FleetSelection()
		sel.Aliases = map[string]string{cA: "use1"}
		e.app.Config.SetFleetSelection(sel)
		defer func() {
			sel.Aliases = nil
			e.app.Config.SetFleetSelection(sel)
		}()

		v := NewHelmChart(client.HmGVR)
		require.NoError(t, v.Init(e.ctx()))
		b := browserOf(t, v)
		b.UpdateTitle()
		assert.Contains(t, b.GetTitle(), "@use1")
	})

	t.Run("merged views say nothing", func(t *testing.T) {
		b := e.browser(t, client.PodGVR)
		b.UpdateTitle()
		assert.NotContains(t, b.GetTitle(), "@")
	})

	t.Run("single cluster is unchanged", func(t *testing.T) {
		s := newFleetApp(t, false, "solo")
		for _, v := range []ResourceViewer{NewHelmChart(client.HmGVR), NewPortForward(client.PfGVR)} {
			require.NoError(t, v.Init(context.WithValue(context.Background(), internal.KeyApp, s.app)))
			b := browserOf(t, v)
			b.UpdateTitle()
			assert.NotContains(t, b.GetTitle(), "@")
		}
		assert.Empty(t, s.app.primaryTag())
	})
}

func TestMetricsColumnsFollowTheClustersListed(t *testing.T) {
	// Beta, unlike the primary, runs a metrics server.
	e := newRouteEnv(t, func(name string, c *fakecluster.Cluster) {
		if name == cB {
			gv := schema.GroupVersion{Group: "metrics.k8s.io", Version: "v1beta1"}
			c.AddResource(metav1.APIResource{Name: "pods", Kind: "PodMetrics", Namespaced: true}, gv)
		}
	})
	b := e.browser(t, client.PodGVR)
	sb, _ := e.app.fleet.Get(cB)
	require.True(t, sb.Conn().HasMetrics())
	assert.False(t, e.app.Conn().HasMetrics())
	assert.True(t, b.hasMetrics(), "beta's CPU and MEM are not hidden by the primary")

	// Pinned to the one that has none, they are.
	pa := e.pinnedPods(t, cA)
	assert.False(t, pa.hasMetrics())
	pb := e.pinnedPods(t, cB)
	assert.True(t, pb.hasMetrics())
}

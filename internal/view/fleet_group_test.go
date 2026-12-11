// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleetgroup"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func groupIDOf(p string) string { return client.GroupFQN(p) }

// grouped makes the session show a row per object.
func (r *routeEnv) grouped() *routeEnv {
	r.app.setGrouping(true)

	return r
}

func TestGroupRowsAreNeverRoutedToTheCurrentContext(t *testing.T) {
	e := newRouteEnv(t)
	id := groupIDOf("default/api")

	t.Run("resolve", func(t *testing.T) {
		s, plain, err := e.app.resolve(id)

		require.ErrorIs(t, err, client.ErrGroupRow)
		assert.Nil(t, s, "no session, least of all the current context")
		assert.Equal(t, "default/api", plain)
	})

	t.Run("everything built on resolve", func(t *testing.T) {
		_, err := e.app.ref(id)
		require.ErrorIs(t, err, client.ErrGroupRow)

		f, _, err := e.app.factoryFor(id)
		require.ErrorIs(t, err, client.ErrGroupRow)
		assert.Nil(t, f)

		c, _, err := e.app.connFor(id)
		require.ErrorIs(t, err, client.ErrGroupRow)
		assert.Nil(t, c)

		_, err = e.app.rowConfig(id)
		require.ErrorIs(t, err, client.ErrGroupRow)

		_, err = e.app.mutate("delete", id)
		require.ErrorIs(t, err, client.ErrGroupRow)

		_, _, err = e.app.accessorFor(client.DpGVR, id)
		require.ErrorIs(t, err, client.ErrGroupRow)
	})

	t.Run("a selection of rows", func(t *testing.T) {
		var ran int
		done, errs := e.app.perRow("delete", []string{id, pathOf(cA, "default/api")}, func(rowRef, string) error {
			ran++
			return nil
		})

		assert.Equal(t, 1, ran, "only the row of a cluster")
		assert.Equal(t, []string{pathOf(cA, "default/api")}, done)
		require.Len(t, errs, 1)
		require.ErrorIs(t, errs[0], client.ErrGroupRow)
	})

	t.Run("without a fleet", func(t *testing.T) {
		a := NewApp(config.NewConfig(nil))
		_, _, err := a.resolve(id)
		require.ErrorIs(t, err, client.ErrGroupRow)
	})

	t.Run("a path that is not one", func(t *testing.T) {
		s, plain, err := e.app.resolve("default/api")
		require.NoError(t, err)
		assert.Equal(t, cA, string(s.Name()), "unqualified paths still go to the current context")
		assert.Equal(t, "default/api", plain)
	})
}

func TestGroupRowIsToldToTheUser(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := NewBrowser(client.DpGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))
	loadRows(t, b, 1)

	id := groupIDOf("default/api")
	require.Equal(t, []string{id}, rowIDs(b))
	selectPath(t, b, id)
	assert.Equal(t, id, b.GetSelectedItem(), "the group is not qualified with a cluster")
	assert.Equal(t, []string{id}, b.GetSelectedItems())

	g, ok := groupTargetOf(b.GetTable().GetModel(), id)
	require.True(t, ok)
	assert.Equal(t, "default/api", g.Path)
	assert.Equal(t, []string{cA, cB}, g.clusters())
	assert.Equal(t, pathOf(cB, "default/api"), g.Members[1].Path)

	e.app.Content.Push(b)
	t.Cleanup(func() { e.app.Content.Pop() })

	// Whatever an action trips on, it is worded once, naming the action.
	_, _, err := e.app.factoryFor(b.GetSelectedItem())
	e.app.Flash().Err(withAction(err, "delete"))
	e.app.Flash().Err(err)

	eventually(t, "message", func() bool {
		return len(e.flashes.matching("Delete acts on one cluster: Shift-G shows a row per cluster")) == 1 &&
			len(e.flashes.matching("This acts on one cluster: Shift-G shows a row per cluster")) == 1
	})
	assert.Empty(t, e.flashes.matching("\x1e"))
	assert.Empty(t, e.flashes.matching("is on 2 clusters"))
}

func TestGroupingSwitches(t *testing.T) {
	e := newRouteEnv(t)
	a := e.app
	assert.False(t, a.grouping(), "the config says no")

	on := true
	a.Config.K9s.FleetView = &config.FleetView{Grouped: &on}
	assert.True(t, a.grouping())

	a.setGrouping(false)
	assert.False(t, a.grouping(), "the session has the last word")
	a.setGrouping(true)
	assert.True(t, a.grouping())

	t.Run("one cluster has none", func(t *testing.T) {
		s := newFleetApp(t, false, "solo")
		s.app.setGrouping(true)
		assert.False(t, s.app.grouping())
		assert.False(t, s.app.groupable(client.DpGVR))
		ctx := context.WithValue(context.Background(), internal.KeyGVR, client.DpGVR)
		assert.Nil(t, s.app.fleetCtx(ctx).Value(internal.KeyFleetGroup), "no grouping asked of the model")
		assert.Nil(t, s.app.groupCtx(ctx).Value(internal.KeyFleetGroup))
	})
}

func TestGroupable(t *testing.T) {
	e := newRouteEnv(t)

	assert.True(t, e.app.groupable(client.DpGVR))
	assert.True(t, e.app.groupable(client.SvcGVR))
	// Only what the renderer knows how to fold is.
	assert.False(t, e.app.groupable(widgetGVR), "custom resources")
	assert.False(t, e.app.groupable(client.SecGVR))
	assert.False(t, e.app.groupable(client.CmGVR))
	assert.False(t, e.app.groupable(client.PodGVR))
	assert.False(t, e.app.groupable(client.NodeGVR))
	assert.False(t, e.app.groupable(client.CtGVR), "made up by k9s")

	e.app.Config.K9s.FleetView = &config.FleetView{Ungrouped: []string{"deployments"}}
	assert.False(t, e.app.groupable(client.DpGVR))
}

func TestFleetCtxAsksForGroupsOnlyWhenTheyApply(t *testing.T) {
	e := newRouteEnv(t)
	spec := func(gvr *client.GVR, path string) *fleetgroup.Spec {
		ctx := context.WithValue(context.Background(), internal.KeyGVR, gvr)
		ctx = context.WithValue(ctx, internal.KeyPath, path)
		s, _ := e.app.fleetCtx(ctx).Value(internal.KeyFleetGroup).(*fleetgroup.Spec)

		return s
	}

	assert.Nil(t, spec(client.DpGVR, ""), "rows per cluster")

	e.app.setGrouping(true)
	assert.NotNil(t, spec(client.DpGVR, ""))
	assert.Nil(t, spec(client.PodGVR, ""), "pods stay as they are")
	assert.Nil(t, spec(widgetGVR, ""), "so does what is not known to fold")
	assert.Nil(t, spec(client.DpGVR, "default/api"), "what hangs from an object")
	assert.Nil(t, fleetlessCtx(e), "a context that does not carry the resource")

	e.app.Config.SetFleetSelection(config.FleetSelection{Contexts: []string{cA}})
	t.Run("aliases", func(t *testing.T) {
		e.app.Config.SetFleetSelection(config.FleetSelection{Contexts: []string{cA, cB}, Aliases: map[string]string{cA: "A"}})
		s := spec(client.DpGVR, "")
		require.NotNil(t, s)
		assert.Equal(t, map[string]string{cA: "A"}, s.Aliases)
	})
}

func fleetlessCtx(e *routeEnv) *fleetgroup.Spec {
	s, _ := e.app.fleetCtx(context.Background()).Value(internal.KeyFleetGroup).(*fleetgroup.Spec)

	return s
}

func TestShiftGTogglesGrouping(t *testing.T) {
	e := newRouteEnv(t).grouped()

	t.Run("deployments", func(t *testing.T) {
		b := NewBrowser(client.DpGVR).(*Browser)
		require.NoError(t, b.Init(e.ctx()))
		b.refreshActions()
		ka, ok := b.Actions().Get(ui.KeyShiftG)
		require.True(t, ok)
		assert.Equal(t, "Group Clusters", ka.Description)
	})

	t.Run("not bound where rows are not grouped", func(t *testing.T) {
		for _, gvr := range []*client.GVR{client.PodGVR, client.SecGVR, widgetGVR} {
			b := NewBrowser(gvr).(*Browser)
			require.NoError(t, b.Init(e.ctx()))
			b.refreshActions()
			_, ok := b.Actions().Get(ui.KeyShiftG)
			assert.False(t, ok, gvr.String())
		}
	})
}

// A resource whose renderer does not know how to fold its rows is listed per
// cluster in a grouped session, and its rows are acted on as such.
func TestUnfoldedResourceKeepsRowsPerCluster(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := e.browser(t, widgetGVR)
	assert.ElementsMatch(t, []string{pathOf(cA, "default/w-alpha"), pathOf(cB, "default/w-beta")}, rowIDs(b))
	assert.False(t, b.GetModel().(interface{ Grouped() bool }).Grouped())

	selectPath(t, b, pathOf(cB, "default/w-beta"))
	env, err := b.GetTable().defaultEnv()
	require.NoError(t, err)
	assert.Equal(t, cB, env["CONTEXT"])
	assert.Equal(t, "w-beta", env["NAME"])
}

func TestGPUKeepsItsShiftG(t *testing.T) {
	e := gpuFleet(t)
	_, b := gpuView(t, e, 6)

	b.refreshActions()
	ka, ok := b.Actions().Get(ui.KeyShiftG)
	require.True(t, ok)
	assert.Equal(t, "Group By Node", ka.Description)
}

func TestFleetModeCommand(t *testing.T) {
	e := newRouteEnv(t)
	a := e.app
	old := config.AppConfigFile
	config.AppConfigFile = filepath.Join(t.TempDir(), "k9s", "config.yaml")
	t.Cleanup(func() { config.AppConfigFile = old })

	require.NoError(t, a.fleetMode([]string{"on"}))
	assert.True(t, a.grouping())
	bb, err := os.ReadFile(config.AppConfigFile)
	require.NoError(t, err)
	assert.Contains(t, string(bb), "grouped: true")

	require.NoError(t, a.fleetMode([]string{"OFF"}))
	assert.False(t, a.grouping())
	assert.False(t, a.Config.K9s.FleetGrouped())
	bb, err = os.ReadFile(config.AppConfigFile)
	require.NoError(t, err)
	assert.Contains(t, string(bb), "grouped: false")

	require.ErrorContains(t, a.fleetMode(nil), "fleet mode on")
	require.ErrorContains(t, a.fleetMode([]string{"maybe"}), `invalid mode "maybe"`)
	assert.False(t, a.grouping(), "a refused command changes nothing")
}

func TestUngroupedTablesKeepTheirRows(t *testing.T) {
	e := newRouteEnv(t).grouped()

	b := e.browser(t, client.PodGVR)
	assert.ElementsMatch(t, []string{pathOf(cA, "default/web"), pathOf(cB, "default/web")}, rowIDs(b))
	assert.False(t, b.GetModel().(interface{ Grouped() bool }).Grouped())
}

func TestGroupedBrowserShowsOneRowPerObject(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := NewBrowser(client.DpGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))
	loadRows(t, b, 1)

	assert.Equal(t, []string{groupIDOf("default/api")}, rowIDs(b))
	hdr := b.GetModel().Peek().Header()
	i, ok := hdr.IndexOf("CLUSTERS", true)
	assert.True(t, ok)
	assert.Positive(t, i, "what names the object comes first")
}

// Whatever a view binds, with a row that stands for several clusters selected,
// is refused: nothing is opened, and nothing is made of the row on the current context.
func TestEveryViewRefusesActionsOnAGroupRow(t *testing.T) {
	e := newRouteEnv(t).grouped()
	// Image scans add actions of their own to the views.
	withScanner(t)
	e.app.Config.K9s.ImageScans.Enable = true
	// What a cluster would have told of the resources.
	for gvr, namespaced := range map[*client.GVR]bool{
		client.RoGVR: true, client.RobGVR: true, client.CrGVR: false, client.CrbGVR: false,
		client.JobGVR: true, client.CjGVR: true, client.PvGVR: false, client.PvcGVR: true, client.SaGVR: true,
	} {
		m := e.app.resMeta()
		if _, err := m.MetaFor(gvr); err == nil {
			continue
		}
		m.RegisterMeta(gvr.String(), &metav1.APIResource{
			Name: gvr.R(), Kind: gvr.R(), Namespaced: namespaced,
			Verbs: metav1.Verbs{"get", "list", "watch", "delete", "patch", "update"},
		})
	}
	asK8sMeta(t, client.StsGVR, client.DsGVR, client.CjGVR, client.JobGVR, client.RsGVR, client.NodeGVR,
		client.RoGVR, client.RobGVR, client.CrGVR, client.CrbGVR, client.PvGVR, client.PvcGVR, client.SaGVR)

	vv := loadCustomViewers()
	gvrs := []*client.GVR{
		client.DpGVR, client.StsGVR, client.DsGVR, client.SvcGVR, client.CjGVR, client.JobGVR,
		client.RsGVR, client.PodGVR, client.NodeGVR, client.CmGVR, client.SecGVR,
		client.RoGVR, client.RobGVR, client.CrGVR, client.CrbGVR, client.PvGVR, client.PvcGVR, client.SaGVR,
	}
	covered := 0
	for _, gvr := range gvrs {
		t.Run(gvr.String(), func(t *testing.T) {
			var v ResourceViewer = NewBrowser(gvr)
			if mv, ok := vv[gvr]; ok {
				if mv.viewerFn != nil {
					v = mv.viewerFn(gvr)
				}
				if mv.enterFn != nil {
					v.GetTable().SetEnterFn(mv.enterFn)
				}
			}
			if err := v.Init(e.ctx()); err != nil {
				t.Skipf("no view of it here: %v", err)
			}
			covered++

			id := groupIDOf("default/thing")
			hdr := model1.Header{model1.HeaderColumn{Name: "NAME"}}
			td := model1.NewTableDataWithRows(gvr, hdr, model1.NewRowEventsWithEvts(
				model1.RowEvent{Row: model1.Row{ID: id, Fields: model1.Fields{"thing"}}},
			))
			tbl := v.GetTable()
			tbl.SetModel(fixedModel{Tabular: tbl.GetModel(), td: td})
			tbl.UpdateUI(tbl.Update(td, false), td)
			tbl.Select(1, 0)
			require.Equal(t, id, tbl.GetSelectedItem())

			pages := e.app.Content.GetPageCount()
			var told error
			e.app.Flash().SetHumanizer(func(err error) (string, bool) {
				told = err

				return "", false
			})
			t.Cleanup(func() { e.app.Flash().SetHumanizer(e.app.groupRowMsg) })
			v.Actions().Range(func(k tcell.Key, ka ui.KeyAction) {
				if ka.Opts.Groups != ui.GroupRefuse || ka.Opts.Shared || ka.Action == nil || ka.Opts.Plugin {
					return
				}
				// What the table does with its own columns and looks, for any row.
				if ka.Description == "Help" || strings.HasPrefix(ka.Description, "Toggle") {
					return
				}
				if strings.HasPrefix(ka.Description, "Sort") {
					tbl.Select(1, 0)
					ka.Action(tcell.NewEventKey(k, 0, tcell.ModNone))
					assert.NoError(t, told, "%s (%s) was refused", ka.Description, tcell.KeyNames[k])
					told = nil
					return
				}
				tbl.Select(1, 0)
				ka.Action(tcell.NewEventKey(k, 0, tcell.ModNone))
				assert.Equal(t, pages, e.app.Content.GetPageCount(), "%s (%s) opened a page", ka.Description, tcell.KeyNames[k])
				assert.ErrorIs(t, told, client.ErrGroupRow, "%s (%s) was not refused", ka.Description, tcell.KeyNames[k])
				told = nil
			})

			// Enter reads: a row no cluster answers for opens nothing, and is
			// told so, but it is never refused to read.
			if b, ok := v.(*Browser); ok {
				tbl.Select(1, 0)
				told = nil
				b.enterCmd(tcell.NewEventKey(tcell.KeyEnter, 0, tcell.ModNone))
				require.NoError(t, told, "enter was refused")
				assert.Equal(t, pages, e.app.Content.GetPageCount(), "enter opened a page of a row of no cluster")
			}
		})
	}
	assert.GreaterOrEqual(t, covered, 10, "the views the guard is checked on")
}

// fixedModel is a model that holds the rows of a table, whatever it lists.
type fixedModel struct {
	ui.Tabular
	td *model1.TableData
}

func (fixedModel) Empty() bool               { return false }
func (f fixedModel) RowCount() int           { return f.td.RowCount() }
func (f fixedModel) Peek() *model1.TableData { return f.td }

// What runs on a row of a table is told the context, the cluster and the name
// of it: a row of several clusters has none, and is not given the current context's.
func TestGroupRowHasNoEnvForPluginsAndHotkeys(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := NewBrowser(client.DpGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))
	loadRows(t, b, 1)
	id := groupIDOf("default/api")
	selectPath(t, b, id)

	tbl := b.GetTable()
	_, err := tbl.rowConfig(id)
	require.ErrorIs(t, err, client.ErrGroupRow)

	env, err := tbl.defaultEnv()
	require.ErrorIs(t, err, client.ErrGroupRow)
	assert.Nil(t, env, "no CONTEXT, CLUSTER or NAME of the current context")

	const refused = "acts on one cluster"
	refusals := func() int { return len(e.flashes.matching(refused)) }

	t.Run("plugin", func(t *testing.T) {
		n := refusals()
		marker := filepath.Join(t.TempDir(), "ran")
		p := &config.Plugin{Description: "touch", Command: "touch", Args: []string{marker}}
		assert.Nil(t, pluginAction(b, p)(tcell.NewEventKey(tcell.KeyRune, 'x', tcell.ModNone)))
		eventually(t, "refusal", func() bool { return refusals() > n })
		assert.NoFileExists(t, marker, "even one that uses no variable")
	})

	t.Run("hotkeys", func(t *testing.T) {
		path := e.app.Config.ContextHotkeysPath()
		require.NoError(t, os.MkdirAll(filepath.Dir(path), 0o750))
		// What the hotkeys run shows on screen: the command tells it ran.
		require.NoError(t, os.WriteFile(path, []byte(`hotKeys:
  plain:
    shortCut: F5
    description: plain
    command: cow moo
  row:
    shortCut: F6
    description: of the row
    command: cow $NAME
`), 0o600))
		aa := ui.NewKeyActions()
		require.NoError(t, hotKeyActions(b, aa))
		n := refusals()

		// One that uses a variable of the row is refused.
		a, ok := aa.Get(tcell.KeyF6)
		require.True(t, ok)
		a.Action(nil)
		eventually(t, "refusal", func() bool { return refusals() > n })
		assert.False(t, e.app.Content.IsTopDialog(), "nothing was run")

		// One that does not is not about the row, and runs.
		a, ok = aa.Get(tcell.KeyF5)
		require.True(t, ok)
		a.Action(nil)
		assert.True(t, e.app.Content.IsTopDialog(), "it ran")
		assert.Equal(t, n+1, refusals(), "and was not refused")
	})

	// A row of one cluster still has it.
	e.app.setGrouping(false)
	b2 := e.browser(t, client.DpGVR)
	selectPath(t, b2, pathOf(cB, "default/api"))
	env, err = b2.GetTable().defaultEnv()
	require.NoError(t, err)
	assert.Equal(t, "api", env["NAME"])
}

// A row of several clusters is not the current context's object to an agent that asks
// what the user is looking at: it says which clusters have it.
func TestSnapshotNamesNoClusterForAGroupRow(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := NewBrowser(client.DpGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))
	loadRows(t, b, 1)
	id := groupIDOf("default/api")
	selectPath(t, b, id)

	ref := e.app.rowRefOf(b.GetTable(), id)
	assert.Empty(t, ref.Cluster, "not the current context's")
	assert.Equal(t, "default", ref.Namespace)
	assert.Equal(t, "api", ref.Name)
	assert.ElementsMatch(t, []string{cA, cB}, ref.Clusters)
	assert.Contains(t, ref.Text(), "2 clusters")
	assert.NotContains(t, ref.Text(), "\x1e")

	one := e.app.rowRefOf(b.GetTable(), pathOf(cB, "default/api"))
	assert.Equal(t, cB, one.Cluster)
	assert.Empty(t, one.Clusters)
}

func groupTable(rows int, names ...string) *model1.TableData {
	hdr := model1.Header{{Name: "NAME"}}
	for _, n := range names {
		hdr = append(hdr, model1.HeaderColumn{Name: n})
	}
	hdr = append(hdr,
		model1.HeaderColumn{Name: model1.ClustersColName},
		model1.HeaderColumn{Name: model1.ClusterNamesColName, Attrs: model1.Attrs{Wide: true}},
		model1.HeaderColumn{Name: model1.ByClusterColName, Attrs: model1.Attrs{Wide: true}})
	re := model1.NewRowEvents(rows)
	for i := range rows {
		f := model1.Fields{fmt.Sprintf("deployment-%03d", i)}
		for range names {
			f = append(f, "1")
		}
		f = append(f, "3", "alpha|bravo|charlie", "alpha(1/1)|bravo(1/1)|charlie(1/1)")
		re.Add(&model1.RowEvent{Row: model1.Row{ID: groupIDOf(fmt.Sprintf("default/d%03d", i)), Fields: f}})
	}

	return model1.NewTableDataWithRows(client.DpGVR, hdr, re)
}

func hiddenNames(h model1.Header) []string {
	var out []string
	for i := range h {
		if h[i].Hide {
			out = append(out, h[i].Name)
		}
	}

	return out
}

// Fitting a table of groups to the screen costs nothing per event: it is
// measured when the width or the columns change, and when it is shown again.
func TestGroupFitMeasuresOnlyWhatChanges(t *testing.T) {
	var f groupFit
	data := groupTable(50, "READY", "UP-TO-DATE", "AVAILABLE", "AGE")

	f.invalidate()
	f.fit(data, 50)
	assert.Equal(t, 1, f.measured)
	assert.Equal(t, []string{"AVAILABLE"}, hiddenNames(data.Header()), "clusters stay")

	for range 5 {
		next := groupTable(50, "READY", "UP-TO-DATE", "AVAILABLE", "AGE")
		f.fit(next, 50)
		assert.Equal(t, []string{"AVAILABLE"}, hiddenNames(next.Header()))
	}
	assert.Equal(t, 1, f.measured, "events measure nothing")

	f.fit(groupTable(50, "READY", "UP-TO-DATE", "AVAILABLE", "AGE"), 200)
	assert.Equal(t, 2, f.measured, "a wider screen")
	f.invalidate()
	f.fit(groupTable(50, "READY", "UP-TO-DATE", "AVAILABLE", "AGE"), 200)
	assert.Equal(t, 3, f.measured, "shown again")
	f.fit(groupTable(50, "READY"), 200)
	assert.Equal(t, 4, f.measured, "other columns")

	wide := groupTable(50, "READY", "UP-TO-DATE", "AVAILABLE", "AGE")
	f.fit(wide, 200)
	assert.Empty(t, hiddenNames(wide.Header()), "room for all of them")
}

// A table of a row per cluster is not a table of groups: nothing is left out.
func TestGroupFitLeavesOtherTablesAlone(t *testing.T) {
	var f groupFit
	hdr := model1.Header{{Name: "CLUSTER"}, {Name: "NAME"}, {Name: "READY"}, {Name: "AVAILABLE"}, {Name: "AGE"}}
	data := model1.NewTableDataWithRows(client.DpGVR, hdr, model1.NewRowEvents(0))

	f.fit(data, 10)

	assert.Empty(t, hiddenNames(data.Header()))
	assert.Zero(t, f.measured)
}

// What is not a view of groups is not asked to fit: no table of a pinned view,
// or of what is not grouped, is touched.
func TestFitGroupsActsOnGroupedViewsOnly(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := NewBrowser(client.DpGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))

	data := groupTable(5, "READY", "AGE")
	b.fitGroups(data)
	assert.Equal(t, 1, b.gfit.measured, "grouped, and of a resource that folds")

	b.pinTo(cA)
	other := groupTable(5, "READY", "AGE")
	b.fitGroups(other)
	assert.Equal(t, 1, b.gfit.measured, "a pinned view lists one cluster")
}

// drawAt tells the app the screen is w columns wide, and draws the table on it.
func drawAt(t *testing.T, b *Browser, w int) {
	t.Helper()

	scr := tcell.NewSimulationScreen("")
	require.NoError(t, scr.Init())
	t.Cleanup(scr.Fini)
	scr.SetSize(w, 40)
	b.SetRect(0, 0, w, 40)
	b.Draw(scr)
}

func groupedDeployments(t *testing.T, e *routeEnv, w int) *Browser {
	t.Helper()

	b := NewBrowser(client.DpGVR).(*Browser)
	require.NoError(t, b.Init(e.ctx()))
	b.drawW.Store(int32(w))
	loadRows(t, b, 1)

	return b
}

// What a table of groups leaves out for the screen stays out when the rows are
// sorted, whatever shows the table.
func TestGroupFitSurvivesSorting(t *testing.T) {
	e := newRouteEnv(t).grouped()
	wide := groupedDeployments(t, e, 300).GetColumnCount()
	b := groupedDeployments(t, e, 40)
	fit := b.GetColumnCount()
	require.Less(t, fit, wide, "something does not fit")

	b.SortColCmd("NAME", false)(nil)
	assert.Equal(t, fit, b.GetColumnCount())
	b.Filter("api")
	assert.Equal(t, fit, b.GetColumnCount())
}

// A table that does not change is fit again when the room it has changes.
func TestGroupFitFollowsTheScreen(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := groupedDeployments(t, e, 300)
	wide := b.GetColumnCount()

	drawAt(t, b, 40)
	narrow := b.GetColumnCount()
	assert.Less(t, narrow, wide)

	drawAt(t, b, 300)
	assert.Equal(t, wide, b.GetColumnCount())
}

// A table that stopped being one of groups is not shown again on every draw
// for a width it was never fit to.
func TestGroupFitForgetsATableThatIsNotOfGroups(t *testing.T) {
	var f groupFit
	f.grouped, f.width = true, 80
	require.True(t, f.resized(40))

	f.fit(model1.NewTableData(client.PodGVR), 40)
	assert.False(t, f.resized(40))
	assert.False(t, f.resized(120))
}

// A view that was grouped and now lists one cluster is not drawn again for every
// draw after the screen is resized.
func TestPinnedViewIsNotRefitOnResize(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := groupedDeployments(t, e, 300)
	require.False(t, b.gfit.resized(b.groupWidth()), "fit to the screen")

	b.pinTo(cA)
	drawAt(t, b, 40)
	assert.False(t, b.gfit.resized(b.groupWidth()), "nothing is left to fit")
}

// What a table shows is not left on screen when the clusters it was listed from
// are all lost, the current one too: the browser holds back what it paints
// while the current context is down, but not this.
func TestRowsOfLostClustersLeaveTheScreen(t *testing.T) {
	for name, grouped := range map[string]bool{"grouped": true, "merged": false} {
		t.Run(name, func(t *testing.T) {
			e := newRouteEnv(t)
			if grouped {
				e.grouped()
			}
			b := NewBrowser(client.DpGVR).(*Browser)
			require.NoError(t, b.Init(e.ctx()))
			loadRows(t, b, 1)
			require.Greater(t, b.GetRowCount(), 1, "rows are shown")

			scr := tcell.NewSimulationScreen("")
			require.NoError(t, scr.Init())
			scr.SetSize(200, 40)
			e.app.SetScreen(scr)
			done := make(chan struct{})
			go func() {
				defer close(done)
				_ = e.app.Application.Run()
			}()
			t.Cleanup(func() {
				e.app.Application.Stop()
				<-done
			})
			e.app.SetRunning(true)

			m, ok := b.GetModel().(interface{ SetRefreshRate(time.Duration) })
			require.True(t, ok)
			m.SetRefreshRate(50 * time.Millisecond)
			ctx := b.prepareContext()
			b.GetModel().AddListener(b)
			t.Cleanup(func() { b.GetModel().RemoveListener(b) })

			for _, c := range e.clusters {
				c.SetReachable(false)
			}
			require.Eventually(t, func() bool {
				for _, s := range e.app.fleet.Sessions() {
					s.Check()
				}
				return !e.app.ConOK() && b.GetModel().Refresh(ctx) != nil
			}, 30*time.Second, 100*time.Millisecond, "every cluster is lost, the current context too")

			require.Eventually(t, func() bool {
				rows := make(chan int, 1)
				e.app.QueueUpdate(func() { rows <- b.GetRowCount() })
				select {
				case n := <-rows:
					return n == 1
				case <-time.After(time.Second):
					return false
				}
			}, 10*time.Second, 100*time.Millisecond, "only the header is left on screen")
		})
	}
}

func TestFirstGroupRow(t *testing.T) {
	id := groupIDOf("default/api")

	got, ok := firstGroupRow([]string{"default/a", id, groupIDOf("default/b")})
	assert.True(t, ok)
	assert.Equal(t, id, got)

	for _, ids := range [][]string{nil, {}, {"default/a", pathOf(cA, "default/b")}} {
		got, ok = firstGroupRow(ids)
		assert.False(t, ok)
		assert.Empty(t, got)
	}
}

// What shares the screen with the table, the agent panel, takes room from it:
// the table is fit to the room it is given, and again when that changes.
func TestGroupFitFollowsTheRoomOfTheTable(t *testing.T) {
	e := newRouteEnv(t).grouped()
	b := groupedDeployments(t, e, 300)
	wide := b.GetColumnCount()

	drawAt(t, b, 40)
	narrow := b.GetColumnCount()
	assert.Less(t, narrow, wide, "the panel opened")

	drawAt(t, b, 300)
	assert.Equal(t, wide, b.GetColumnCount(), "the panel closed")
}

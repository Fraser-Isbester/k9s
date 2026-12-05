// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleetgroup"
	"github.com/derailed/k9s/internal/ui"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func groupIDOf(p string) string { return client.GroupFQN(p) }

// grouped makes the session show a row per object.
func (r *routeEnv) grouped() *routeEnv {
	r.app.setGrouping(true)

	return r
}

func TestGroupRowsAreNeverRoutedToThePrimary(t *testing.T) {
	e := newRouteEnv(t)
	id := groupIDOf("default/api")

	t.Run("resolve", func(t *testing.T) {
		s, plain, err := e.app.resolve(id)

		require.ErrorIs(t, err, client.ErrGroupRow)
		assert.Nil(t, s, "no session, least of all the primary")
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
		assert.Equal(t, cA, string(s.Name()), "unqualified paths still go to the primary")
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

	kind, n, ok := e.app.groupInfo(b.GetTable(), id)
	require.True(t, ok)
	assert.Equal(t, "deployment", kind)
	assert.Equal(t, 2, n)

	e.app.Content.Push(b)
	t.Cleanup(func() { e.app.Content.Pop() })

	// Whatever an action trips on, it is worded once.
	_, _, err := e.app.factoryFor(b.GetSelectedItem())
	e.app.Flash().Err(err)

	eventually(t, "message", func() bool {
		return len(e.flashes.matching("deployment default/api is on 2 clusters: press Shift-G for per-cluster rows")) == 1
	})
	assert.Empty(t, e.flashes.matching("\x1e"))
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
	assert.True(t, e.app.groupable(widgetGVR))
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
		b := NewBrowser(client.PodGVR).(*Browser)
		require.NoError(t, b.Init(e.ctx()))
		b.refreshActions()
		_, ok := b.Actions().Get(ui.KeyShiftG)
		assert.False(t, ok)
	})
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

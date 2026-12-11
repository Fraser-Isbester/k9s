// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newContextView returns an initialized Contexts view over the app.
func newContextView(t *testing.T, e *fleetEnv) *Context {
	t.Helper()

	c, ok := NewContext(client.CtGVR).(*Context)
	require.True(t, ok)
	require.NoError(t, c.Init(context.WithValue(context.Background(), internal.KeyApp, e.app)))

	return c
}

// contextRows lists and renders the contexts the way the view's model does.
func contextRows(t *testing.T, c *Context) map[string]model1.Fields {
	t.Helper()

	ctx := c.fleetContext(context.Background())
	acc, err := dao.AccessorFor(c.App().factory, client.CtGVR)
	require.NoError(t, err)
	oo, err := acc.List(ctx, "")
	require.NoError(t, err)

	rows := make(map[string]model1.Fields, len(oo))
	var r render.Context
	for _, o := range oo {
		row := model1.NewRow(6)
		require.NoError(t, r.Render(o, "", &row))
		rows[row.ID] = row.Fields
	}

	return rows
}

func TestContextViewKeys(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	c := newContextView(t, e)

	aa := c.Actions()
	for _, k := range []tcell.Key{ui.KeySpace, tcell.KeyCtrlSpace, tcell.KeyCtrlBackslash} {
		_, ok := aa.Get(k)
		assert.True(t, ok, "marking is back: %v", k)
	}
	a, ok := aa.Get(ui.KeyU)
	require.True(t, ok)
	assert.Equal(t, "Use as Fleet", a.Description)
	_, ok = aa.Get(ui.KeyShiftA)
	assert.False(t, ok)
}

func TestContextViewFleetColumns(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma", "delta")
	e.dial(t)
	a := e.app
	a.Config.SetFleetSelection(sel("alpha", "beta", "gamma"))
	c := newContextView(t, e)

	rows := contextRows(t, c)
	require.Len(t, rows, 4)
	// NAME, CLUSTER, AUTHINFO, NAMESPACE, FLEET, HEALTH
	assert.Equal(t, []string{"member", "live"}, []string(rows["alpha"][4:]))
	assert.Equal(t, []string{"member", "live"}, []string(rows["beta"][4:]))
	assert.Equal(t, []string{"member", "live"}, []string(rows["gamma"][4:]))
	assert.Equal(t, []string{"", ""}, []string(rows["delta"][4:]), "not a member")

	// The columns follow the health of the sessions.
	e.clusters["beta"].SetReachable(false)
	for range int(a.Config.K9s.MaxConnRetry) + 1 {
		a.checkFleet(t.Context())
	}
	rows = contextRows(t, c)
	assert.Equal(t, []string{"member", "offline"}, []string(rows["beta"][4:]))
	assert.Equal(t, []string{"member", "live"}, []string(rows["gamma"][4:]))

	e.clusters["beta"].SetReachable(true)
	a.checkFleet(t.Context())
	eventually(t, "beta back", func() bool {
		return contextRows(t, c)["beta"][5] == fleet.Ready.String()
	})
}

func TestContextViewFleetColumnsSingle(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")
	c := newContextView(t, e)

	for n, f := range contextRows(t, c) {
		assert.Equal(t, []string{"", ""}, []string(f[4:]), n)
	}
}

func TestContextViewColumnsOfMemberNotYetDialed(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta")
	c := newContextView(t, e)

	rows := contextRows(t, c)
	assert.Equal(t, []string{"member", "live"}, []string(rows["alpha"][4:]))
	assert.Equal(t, []string{"member", "connecting"}, []string(rows["beta"][4:]))
}

func TestContextViewRefusesToChangeMembers(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	a := e.app

	for _, what := range []string{"delete", "rename"} {
		err := a.checkNotMember("beta", what)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "member of the fleet")
		assert.Contains(t, err.Error(), what)
	}
	require.NoError(t, a.checkNotMember("delta", "delete"), "not a member")

	// The rename dialog's callback refuses all the same.
	c := newContextView(t, e)
	err := c.renameDialogCallback(nil, "alpha")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "member of the fleet")

	// Alone, any context can be changed.
	single := newFleetApp(t, false, "alpha", "beta")
	require.NoError(t, single.app.checkNotMember("alpha", "delete"))
}

// markRows marks the rows of the contexts and leaves the cursor on the last.
func markRows(t *testing.T, c *Context, ctxs ...string) {
	t.Helper()

	tbl := c.GetTable()
	for _, n := range ctxs {
		var row int
		eventually(t, "row "+n, func() bool {
			for r := 1; r < tbl.GetRowCount(); r++ {
				if id, ok := tbl.GetRowID(r); ok && id == n {
					row = r
					return true
				}
			}
			return false
		})
		tbl.Select(row, 0)
		tbl.ToggleMark()
	}
}

func TestContextViewUseMarkedAsFleet(t *testing.T) {
	uu := map[string]struct {
		marked  []string
		cursor  string
		current string
		ctxs    []string
	}{
		"cursor_is_current":     {marked: []string{"alpha", "beta", "gamma"}, cursor: "gamma", current: "gamma", ctxs: []string{"gamma", "alpha", "beta"}},
		"current_stays_current": {marked: []string{"gamma", "alpha"}, cursor: "beta", current: "alpha", ctxs: []string{"alpha", "gamma"}},
		"first_is_current":      {marked: []string{"gamma", "beta"}, cursor: "alpha", current: "beta", ctxs: []string{"beta", "gamma"}},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := newFleetApp(t, false, "alpha", "beta", "gamma")
			runApp(t, e)
			a := e.app
			c := newContextView(t, e)
			b, ok := c.ResourceViewer.(*Browser)
			require.True(t, ok)
			loadRows(t, b, 3)

			markRows(t, c, u.marked...)
			eventually(t, "cursor", func() bool {
				for r := 1; r < c.GetTable().GetRowCount(); r++ {
					if id, _ := c.GetTable().GetRowID(r); id == u.cursor {
						c.GetTable().Select(r, 0)
						return true
					}
				}
				return false
			})
			require.Equal(t, u.cursor, c.GetTable().GetSelectedItem())

			assert.Nil(t, c.useFleetCmd(nil))
			waitReady(t, a, len(u.ctxs))

			sel := a.Config.FleetSelection()
			assert.Equal(t, u.ctxs, sel.Contexts)
			assert.Equal(t, u.current, sel.Current)
			assert.Equal(t, u.current, a.Config.ActiveContextName())
			assert.Empty(t, c.GetTable().MarkedItems(), "marks are spent")
		})
	}
}

func TestContextViewEnterOnUnmarkedRowSwitches(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	runApp(t, e)
	a := e.app
	c := newContextView(t, e)

	c.useCtx(a, nil, client.CtGVR, "beta")

	assert.Equal(t, "beta", a.Config.ActiveContextName())
	assert.Equal(t, []string{"beta"}, names(a))
	assert.False(t, a.Config.FleetSelection().IsFleet())
}

func TestContextViewUseFleetNeedsMarks(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")
	msgs := runApp(t, e)
	c := newContextView(t, e)

	assert.Nil(t, c.useFleetCmd(nil))

	eventually(t, "a warning", func() bool {
		for _, m := range msgs() {
			if m.Level == model.FlashWarn {
				return true
			}
		}
		return false
	})
	assert.Equal(t, []string{"alpha"}, names(e.app))
}

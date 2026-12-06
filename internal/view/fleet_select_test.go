// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"path/filepath"
	"sync"
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureFlash collects what the app flashes through its flash model.
// flashReaders holds the one reader of each app's messages: a second one would
// take every other message from the first.
var flashReaders sync.Map

func captureFlash(t *testing.T, a *App) func() []model.LevelMessage {
	t.Helper()

	if got, ok := flashReaders.Load(a); ok {
		return got.(func() []model.LevelMessage)
	}
	t.Cleanup(func() { flashReaders.Delete(a) })

	var (
		mx  sync.Mutex
		all []model.LevelMessage
	)
	go func() {
		for m := range a.Flash().Channel() {
			mx.Lock()
			all = append(all, m)
			mx.Unlock()
		}
	}()

	read := func() []model.LevelMessage {
		mx.Lock()
		defer mx.Unlock()

		return append([]model.LevelMessage(nil), all...)
	}
	flashReaders.Store(a, read)

	return read
}

func withFleets(a *App) {
	a.Config.K9s.Fleets = map[string]*config.Fleet{
		"prod": {
			Contexts: []string{"beta", "gamma"},
			Aliases:  map[string]string{"beta": "b"},
			Colors:   map[string]string{"gamma": "red"},
		},
		"all": {Contexts: []string{"alpha", "beta", "gamma"}},
	}
}

func TestSelectionFor(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma", "delta")
	a := e.app
	withFleets(a)

	uu := map[string]struct {
		arg      string
		contexts []string
		primary  string
		name     string
		err      string
	}{
		"one":            {arg: "beta", contexts: []string{"beta"}, primary: "beta"},
		"one_current":    {arg: "alpha", contexts: []string{"alpha"}, primary: "alpha"},
		"list_current":   {arg: "alpha,beta", contexts: []string{"alpha", "beta"}, primary: "alpha"},
		"list_keeps":     {arg: "beta, alpha ,gamma", contexts: []string{"beta", "alpha", "gamma"}, primary: "alpha"},
		"list_first":     {arg: "gamma,beta", contexts: []string{"gamma", "beta"}, primary: "gamma"},
		"list_trailing":  {arg: "beta,gamma,", contexts: []string{"beta", "gamma"}, primary: "beta"},
		"list_dupes":     {arg: "beta,gamma,beta", contexts: []string{"beta", "gamma"}, primary: "beta"},
		"all":            {arg: "*", contexts: []string{"alpha", "beta", "delta", "gamma"}, primary: "alpha"},
		"fleet":          {arg: "fleet:prod", contexts: []string{"beta", "gamma"}, primary: "beta", name: "prod"},
		"fleet_with_ctx": {arg: "fleet:all", contexts: []string{"alpha", "beta", "gamma"}, primary: "alpha", name: "all"},
		"unknown_ctx":    {arg: "beta,nope", err: "not found in kubeconfig: nope"},
		"unknown_one":    {arg: "nope", err: "not found in kubeconfig: nope"},
		"unknown_fleet":  {arg: "fleet:nope", err: `fleet "nope" not found in config, available fleets: all, prod`},
		"malformed":      {arg: "fleet:", err: "invalid fleet selector"},
		"malformed_mix":  {arg: "beta,*", err: "can't be combined"},
		"blank":          {arg: " , ", err: "no context given"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			sel, err := a.selectionFor(u.arg)
			if u.err != "" {
				require.ErrorContains(t, err, u.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, u.contexts, sel.Contexts)
			assert.Equal(t, u.primary, sel.Primary)
			assert.Equal(t, u.name, sel.Name)
		})
	}
}

func TestNamedFleetDecorations(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	a := e.app
	withFleets(a)

	sel, err := a.selectionFor("fleet:prod")
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"beta": "b"}, sel.Aliases)
	assert.Equal(t, map[string]string{"gamma": "red"}, sel.Colors)
}

func TestContextArgSelectsNamedFleet(t *testing.T) {
	uu := map[string]func(t *testing.T, a *App) error{
		"at": func(_ *testing.T, a *App) error {
			return a.useContextArg(cmd.NewInterpreter("pods @fleet:prod"))
		},
		"ctx_cmd": func(_ *testing.T, a *App) error {
			return useContext(a, "fleet:prod")
		},
	}

	for k, use := range uu {
		t.Run(k, func(t *testing.T) {
			e := newFleetApp(t, false, "alpha", "beta", "gamma")
			runApp(t, e)
			a := e.app
			withFleets(a)

			require.NoError(t, use(t, a))
			waitReady(t, a, 2)

			sel := a.Config.FleetSelection()
			assert.Equal(t, "prod", sel.Name)
			assert.Equal(t, []string{"beta", "gamma"}, sel.Contexts)
			assert.Equal(t, "beta", sel.Primary)
			assert.Equal(t, map[string]string{"gamma": "red"}, sel.Colors)
			assert.Equal(t, []string{"beta", "gamma"}, names(a))
			assert.Equal(t, "beta", a.Config.ActiveContextName())
			assert.True(t, a.isFleet())
		})
	}
}

func TestContextArgSelectsAdHocFleetAndAll(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	runApp(t, e)
	a := e.app

	require.NoError(t, a.useContextArg(cmd.NewInterpreter("pods kube-system @alpha,gamma")))
	waitReady(t, a, 2)
	assert.Equal(t, []string{"alpha", "gamma"}, names(a))
	assert.Empty(t, a.Config.FleetSelection().Name)

	require.NoError(t, useContext(a, "*"))
	waitReady(t, a, 3)
	assert.Equal(t, []string{"alpha", "gamma", "beta"}, names(a))
	assert.Equal(t, "alpha", a.Fleet().Primary().Context())

	require.NoError(t, a.useContextArg(cmd.NewInterpreter("pods @alpha")))
	assert.Equal(t, []string{"alpha"}, names(a))
}

func TestUnknownFleetFlashesAndChangesNothing(t *testing.T) {
	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	msgs := runApp(t, e)
	a := e.app
	require.NoError(t, a.command.Init(filepath.Join(t.TempDir(), "aliases.yaml")))
	sn := takeSnapshot(a)
	before := a.Config.FleetSelection()

	for _, line := range []string{"pods @fleet:nope", "pods @alpha,nope", "pods @fleet:"} {
		require.NoError(t, a.command.run(cmd.NewInterpreter(line), "", true, true), line)

		assert.Equal(t, before, a.Config.FleetSelection(), line)
		assert.Equal(t, []string{"alpha", "beta", "gamma"}, names(a), line)
		for n, s := range sn.sessions {
			got, _ := a.Fleet().Get(n)
			assert.Same(t, s, got)
			assert.Zero(t, sn.pfs[n].stops.Load())
		}
	}
	eventually(t, "error flashes", func() bool {
		var errs int
		for _, m := range msgs() {
			if m.Level == model.FlashErr {
				errs++
			}
		}
		return errs == 3
	})
	var texts []string
	for _, m := range msgs() {
		texts = append(texts, m.Text)
	}
	assert.Contains(t, texts[0], `fleet "nope" not found`)
	assert.Contains(t, texts[1], "not found in kubeconfig")
}

func TestFleetFromMarks(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta", "gamma")
	a := e.app
	a.Config.SetFleetSelection(config.FleetSelection{
		Contexts: []string{"alpha"}, Primary: "alpha",
		Aliases: map[string]string{"alpha": "a", "gamma": "g"},
		Colors:  map[string]string{"beta": "red"},
	})

	uu := map[string]struct {
		marked  []string
		cursor  string
		ctxs    []string
		primary string
	}{
		"cursor_marked":  {marked: []string{"alpha", "beta", "gamma"}, cursor: "gamma", ctxs: []string{"gamma", "alpha", "beta"}, primary: "gamma"},
		"current_marked": {marked: []string{"alpha", "beta"}, cursor: "gamma", ctxs: []string{"alpha", "beta"}, primary: "alpha"},
		"first_marked":   {marked: []string{"beta", "gamma"}, cursor: "alpha", ctxs: []string{"beta", "gamma"}, primary: "beta"},
		"single":         {marked: []string{"gamma"}, cursor: "gamma", ctxs: []string{"gamma"}, primary: "gamma"},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			sel := a.fleetFromMarks(u.marked, u.cursor)
			assert.Equal(t, u.ctxs, sel.Contexts)
			assert.Equal(t, u.primary, sel.Primary)
			assert.Empty(t, sel.Name)
			assert.NoError(t, config.ValidateSelection(sel, []string{"alpha", "beta", "gamma"}))
		})
	}

	sel := a.fleetFromMarks([]string{"beta", "gamma"}, "beta")
	assert.Equal(t, map[string]string{"gamma": "g"}, sel.Aliases, "decorations of members stay")
	assert.Equal(t, map[string]string{"beta": "red"}, sel.Colors)
}

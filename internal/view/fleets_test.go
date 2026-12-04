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
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fleetsEnv is a fleet of three clusters with a config file of its own.
type fleetsEnv struct {
	*fleetEnv
	direct   func() []string
	confirms []string
	accept   bool
	path     string
}

func newFleetsEnv(t *testing.T) *fleetsEnv {
	t.Helper()

	old := config.AppConfigFile
	path := filepath.Join(t.TempDir(), "k9s", "config.yaml")
	config.AppConfigFile = path
	t.Cleanup(func() { config.AppConfigFile = old })

	e := newFleetApp(t, true, "alpha", "beta", "gamma")
	e.dial(t)
	fe := &fleetsEnv{fleetEnv: e, path: path}
	e.app.confirmFn = func(title, msg string, ok func()) {
		fe.confirms = append(fe.confirms, title+": "+msg)
		if fe.accept {
			ok()
		}
	}
	msgs := captureFlash(t, e.app)
	fe.direct = func() []string {
		var out []string
		for _, m := range msgs() {
			out = append(out, m.Text)
		}
		for _, f := range e.flashes.matching("") {
			out = append(out, f.text)
		}

		return out
	}

	return fe
}

func (f *fleetsEnv) flashed(sub string) bool {
	for _, tx := range f.direct() {
		if strings.Contains(tx, sub) {
			return true
		}
	}

	return false
}

// run runs a command the way the prompt does.
func (f *fleetsEnv) run(line string) {
	f.app.command.specialCmd(cmd.NewInterpreter(line), false)
}

func TestFleetSave(t *testing.T) {
	e := newFleetsEnv(t)
	a := e.app
	a.Config.SetFleetSelection(config.FleetSelection{
		Contexts: []string{"gamma", "alpha", "beta"}, Primary: "alpha",
		Aliases: map[string]string{"alpha": "al"},
		Colors:  map[string]string{"beta": "red"},
	})

	e.run("fleet save prod")

	eventually(t, "the flash", func() bool { return e.flashed("Fleet prod saved: 3 contexts") })
	assert.Empty(t, e.confirms)
	assert.Equal(t, "prod", a.Config.FleetSelection().Name)
	assert.Equal(t, "prod", a.fleetView().Name, "the header names the fleet")

	back := mock.NewMockConfig(t)
	require.NoError(t, back.Load(e.path, true))
	got, ok := back.FleetDef("prod")
	require.True(t, ok)
	assert.Equal(t, config.Fleet{
		Contexts: []string{"gamma", "alpha", "beta"},
		Aliases:  map[string]string{"alpha": "al"},
		Colors:   map[string]string{"beta": "red"},
	}, got, "the order and the decorations are kept")
	assert.True(t, a.Config.HasFleet("prod"))
}

func TestFleetSaveRefusals(t *testing.T) {
	e := newFleetsEnv(t)
	a := e.app

	uu := map[string]struct {
		line string
		err  string
	}{
		"bad_name":    {line: "fleet save a:b", err: `invalid fleet name "a:b"`},
		"sign_name":   {line: "fleet save +a", err: "invalid fleet name"},
		"no_name":     {line: "fleet save", err: "Use `fleet save <name>`"},
		"two_names":   {line: "fleet save a b", err: "Use `fleet save <name>`"},
		"unknown_sub": {line: "fleet frobnicate", err: `unknown fleet command "frobnicate"`},
		"rm_no_name":  {line: "fleet rm", err: "Use `fleet rm <name>`"},
		"rm_unknown":  {line: "fleet rm nope", err: `fleet "nope" not found in config, available fleets: none`},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e.run(u.line)
			eventually(t, "the error", func() bool { return e.flashed(u.err) })
		})
	}

	assert.Empty(t, a.Config.FleetNames())
	assert.Empty(t, e.confirms)
	assert.Empty(t, a.Config.FleetSelection().Name)

	t.Run("single_cluster", func(t *testing.T) {
		s := newFleetsEnv(t)
		require.NoError(t, adjust(t, s.app, "-beta,-gamma"))

		s.run("fleet save solo")

		eventually(t, "the error", func() bool { return s.flashed("nothing to save: this is a single cluster") })
		assert.Empty(t, s.app.Config.FleetNames())
	})
}

func TestFleetSaveOverwritesOnlyOnConfirmation(t *testing.T) {
	e := newFleetsEnv(t)
	a := e.app
	require.NoError(t, a.Config.SaveFleet("prod", config.FleetSelection{Contexts: []string{"alpha", "beta"}}))
	a.Config.SetFleetSelection(config.FleetSelection{Contexts: []string{"alpha", "beta", "gamma"}, Primary: "alpha"})

	e.run("fleet save prod")
	require.Len(t, e.confirms, 1)
	assert.Equal(t, `Overwrite: Fleet "prod" is already saved with 2 contexts. Replace it with these 3?`, e.confirms[0])
	def, _ := a.Config.FleetDef("prod")
	assert.Equal(t, []string{"alpha", "beta"}, def.Contexts, "declined, so nothing is written")
	assert.Empty(t, a.Config.FleetSelection().Name)

	e.accept = true
	e.run("fleet save prod")
	require.Len(t, e.confirms, 2)
	def, _ = a.Config.FleetDef("prod")
	assert.Equal(t, []string{"alpha", "beta", "gamma"}, def.Contexts)
	assert.Equal(t, "prod", a.Config.FleetSelection().Name)

	// Saving what is saved says so, and asks nothing.
	e.run("fleet save prod")
	assert.Len(t, e.confirms, 2)
	eventually(t, "the flash", func() bool { return e.flashed("Fleet prod is already saved as it is") })
}

func TestFleetSaveAfterAdjusting(t *testing.T) {
	e := newFleetsEnv(t)
	a := e.app
	require.NoError(t, adjust(t, a, "-gamma"))
	assert.Equal(t, "ad-hoc", fleetLabel(a.Config.FleetSelection()))

	e.run("fleet save duo")

	eventually(t, "the flash", func() bool { return e.flashed("Fleet duo saved: 2 contexts") })
	def, _ := a.Config.FleetDef("duo")
	assert.Equal(t, []string{"alpha", "beta"}, def.Contexts)
	assert.Equal(t, "duo", fleetLabel(a.Config.FleetSelection()))

	// Adding a member makes it another fleet again.
	require.NoError(t, adjust(t, a, "+gamma"))
	assert.Equal(t, "ad-hoc", fleetLabel(a.Config.FleetSelection()))
}

func TestFleetRemove(t *testing.T) {
	e := newFleetsEnv(t)
	a := e.app
	require.NoError(t, a.Config.SaveFleet("prod", config.FleetSelection{Contexts: []string{"alpha", "beta"}}))
	require.NoError(t, a.Config.SaveFleet("dev", config.FleetSelection{Contexts: []string{"beta", "gamma"}}))
	a.Config.SetFleetSelection(config.FleetSelection{Name: "prod", Contexts: []string{"alpha", "beta"}, Primary: "alpha"})

	e.run("fleet rm prod")
	require.Equal(t, []string{`Delete: Delete fleet "prod" from the config?`}, e.confirms)
	assert.Equal(t, []string{"dev", "prod"}, a.Config.FleetNames(), "declined, so it stays")

	e.accept = true
	e.run("fleet rm prod")

	eventually(t, "the flash", func() bool { return e.flashed("Fleet prod deleted") })
	assert.Equal(t, []string{"dev"}, a.Config.FleetNames())
	assert.Empty(t, a.Config.FleetSelection().Name, "the fleet that runs goes on as an ad-hoc one")
	assert.Equal(t, []string{"alpha", "beta"}, a.Config.FleetSelection().Contexts)

	back := mock.NewMockConfig(t)
	require.NoError(t, back.Load(e.path, true))
	assert.Equal(t, []string{"dev"}, back.FleetNames())

	e.run("fleet rm dev")
	assert.Empty(t, a.Config.FleetNames())
}

func TestFleetsViewListsTheFleets(t *testing.T) {
	e := newFleetsEnv(t)
	a := e.app
	require.NoError(t, a.Config.SaveFleet("prod", config.FleetSelection{
		Contexts: []string{"alpha", "beta"}, Aliases: map[string]string{"beta": "bee"},
	}))
	require.NoError(t, a.Config.SaveFleet("lost", config.FleetSelection{Contexts: []string{"alpha", "nowhere"}}))
	require.NoError(t, a.Config.SaveFleet("all", config.FleetSelection{Contexts: []string{"alpha", "beta", "gamma"}}))
	a.Config.SetFleetSelection(config.FleetSelection{Name: "all", Contexts: []string{"alpha", "beta", "gamma"}, Primary: "alpha"})

	v := NewFleets(client.FlGVR)
	require.NoError(t, v.Init(context.WithValue(context.Background(), internal.KeyApp, a)))
	b := v.(*Fleets).ResourceViewer.(*Browser)
	loadRows(t, b, 3)

	assert.Equal(t, []string{"all", "lost", "prod"}, rowIDs(b))
	rows := map[string][]string{}
	md := b.GetModel().Peek()
	md.RowsRange(func(_ int, re model1.RowEvent) bool {
		rows[re.Row.ID] = []string(re.Row.Fields)

		return true
	})
	assert.Equal(t, []string{"all(*)", "3", "alpha, beta, gamma"}, rows["all"], "the active one is marked")
	assert.Equal(t, []string{"lost", "2", "alpha, nowhere (missing)"}, rows["lost"], "a member that has no context is called out")
	assert.Equal(t, []string{"prod", "2", "alpha, bee"}, rows["prod"], "aliases name the members")

	_, hasPrimary := b.Actions().Get(ui.KeyShiftA)
	assert.False(t, hasPrimary)
}

func TestFleetsViewEnterUsesTheFleet(t *testing.T) {
	e := newFleetsEnv(t)
	a := e.app
	require.NoError(t, a.Config.SaveFleet("pair", config.FleetSelection{
		Contexts: []string{"gamma", "beta"}, Aliases: map[string]string{"beta": "bee"},
	}))
	v := NewFleets(client.FlGVR)
	require.NoError(t, v.Init(context.WithValue(context.Background(), internal.KeyApp, a)))
	b := v.(*Fleets).ResourceViewer.(*Browser)
	loadRows(t, b, 1)
	sn := takeSnapshot(a)
	runApp(t, e.fleetEnv)

	v.(*Fleets).useFleet(a, nil, client.FlGVR, "pair")

	waitReady(t, a, 2)
	assert.Equal(t, []string{"gamma", "beta"}, a.Config.FleetSelection().Contexts)
	assert.Equal(t, "pair", a.Config.FleetSelection().Name)
	assert.Equal(t, "pair", a.fleetView().Name)
	assert.Equal(t, map[string]string{"beta": "bee"}, a.Config.FleetSelection().Aliases)
	assert.Equal(t, "gamma", a.Config.ActiveContextName())
	_, ok := a.Fleet().Get("alpha")
	assert.False(t, ok)
	assert.Equal(t, int32(1), sn.pfs["alpha"].stops.Load())

	// An unknown fleet is reported, and nothing changes.
	v.(*Fleets).useFleet(a, nil, client.FlGVR, "nope")
	assert.Equal(t, "pair", a.Config.FleetSelection().Name)
	eventually(t, "the error", func() bool { return e.flashed(`fleet "nope" not found in config`) })
}

func TestFleetRender(t *testing.T) {
	var r render.Fleet

	h := r.Header("")
	assert.Equal(t, "NAME", h[0].Name)
	assert.Equal(t, "CONTEXTS", h[1].Name)
	assert.Equal(t, "MEMBERS", h[2].Name)

	var row model1.Row
	require.Error(t, r.Render("nope", "", &row))
}

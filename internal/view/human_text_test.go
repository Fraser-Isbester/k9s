// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eksCtx is the kind of context name that breaks naive formatting: it holds
// colons and a slash.
const eksCtx = "arn:aws:eks:us-east-1:123:cluster/prod"

func noSep(t *testing.T, what, s string) {
	t.Helper()

	assert.NotContains(t, s, client.ClusterSep, what)
}

func TestDisplayPathHonorsAliases(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	a := e.app
	qp := client.ClusterFQN(eksCtx, "default/web")

	assert.Equal(t, "default/web@"+eksCtx, a.displayPath(qp))
	assert.Equal(t, "default/web", a.displayPath("default/web"))

	sel := a.Config.FleetSelection()
	sel.Aliases = map[string]string{eksCtx: "prod"}
	a.Config.SetFleetSelection(sel)
	assert.Equal(t, "default/web@prod", a.displayPath(qp))
}

func TestHumanTextHasNoSeparator(t *testing.T) {
	e := newFleetApp(t, false, "alpha")
	a := e.app
	qp := client.ClusterFQN(eksCtx, "default/web")
	dir := t.TempDir()

	t.Run("live-view", func(t *testing.T) {
		v := NewLiveView(a, "Describe", model.NewDescribe(client.PodGVR, qp))
		v.updateTitle()
		noSep(t, "title", v.GetTitle())
		assert.Contains(t, v.GetTitle(), "default/web@"+eksCtx)

		name := v.saveName()
		noSep(t, "file name", name)
		assert.NotContains(t, name, "/")
		path, err := saveYAML(dir, name, "x")
		require.NoError(t, err)
		assert.Equal(t, dir, filepath.Dir(path))
		noSep(t, "saved path", path)
	})

	t.Run("log", func(t *testing.T) {
		lv := NewLog(client.PodGVR, &dao.LogOptions{Path: "default/web"})
		lv.app, lv.cluster = a, eksCtx
		noSep(t, "log name", lv.logName())
		assert.Equal(t, "default/web@"+eksCtx, lv.logName())

		path, err := saveData(dir, lv.logName(), "line")
		require.NoError(t, err)
		assert.Equal(t, dir, filepath.Dir(path))
		noSep(t, "saved log", path)
	})

	t.Run("table-dump", func(t *testing.T) {
		fPath, err := computeFilename(dir, "default", "pods", a.displayPath(qp))
		require.NoError(t, err)
		assert.Equal(t, dir, filepath.Dir(fPath))
		noSep(t, "dump name", fPath)
	})

	t.Run("batch-errors", func(t *testing.T) {
		_, errs := a.perRow("kill", []string{qp}, func(rowRef, string) error { return errors.New("boom") })
		require.Len(t, errs, 1)
		noSep(t, "perRow error", errs[0].Error())
		noSep(t, "joined", joinErrs(errs))
	})

	t.Run("flash-and-title-net", func(t *testing.T) {
		raw := "Delete resource pods " + qp
		f := model.NewFlash(0)
		f.SetMessage(model.FlashInfo, raw)
		m := <-f.Channel()
		noSep(t, "flash", m.Text)
		assert.Contains(t, m.Text, "default/web@"+eksCtx)
	})
}

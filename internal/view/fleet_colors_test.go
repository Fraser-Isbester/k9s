// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLogsFleetCarryClusterColors(t *testing.T) {
	e := newRouteEnv(t)
	sel := e.app.Config.FleetSelection()
	sel.Colors = map[string]string{cA: "orange", cB: "#112233"}
	e.app.Config.SetFleetSelection(sel)
	lx := deployExtender(t, e)

	lv, err := lx.newFleetLog("default/api")
	require.NoError(t, err)

	ss := lv.model.Sources()
	require.Len(t, ss, 2)
	assert.Equal(t, "#ffa500", ss[0].Opts.ClusterColor)
	assert.Equal(t, "#112233", ss[1].Opts.ClusterColor)

	// A cluster without a color, or with one that is no color, is painted as before.
	sel.Colors = map[string]string{cB: "chartreusish"}
	e.app.Config.SetFleetSelection(sel)
	lv, err = lx.newFleetLog("default/api")
	require.NoError(t, err)
	for _, s := range lv.model.Sources() {
		assert.Empty(t, s.Opts.ClusterColor)
	}
}

func TestMergedTableColorsTheClusterCell(t *testing.T) {
	e := newRouteEnv(t)
	sel := e.app.Config.FleetSelection()
	sel.Colors = map[string]string{cB: "dodgerblue"}
	e.app.Config.SetFleetSelection(sel)
	b := e.browser(t, client.PodGVR)

	col, ok := b.HeaderIndex(model1.ClusterColName)
	require.True(t, ok)
	nameCol, ok := b.HeaderIndex("NAME")
	require.True(t, ok)

	var colored, plain int
	for r := 1; r < b.GetRowCount(); r++ {
		cluster := strings.TrimSpace(b.GetCell(r, col).Text)
		name := b.GetCell(r, nameCol)
		switch cluster {
		case cB:
			colored++
			assert.Equal(t, tcell.ColorDodgerBlue.TrueColor(), b.GetCell(r, col).Color, "cluster cell of %s", cluster)
		default:
			plain++
			assert.NotEqual(t, tcell.ColorDodgerBlue.TrueColor(), b.GetCell(r, col).Color)
		}
		// What the status says of the row is not painted over.
		assert.NotEqual(t, tcell.ColorDodgerBlue.TrueColor(), name.Color, "name cell of %s", cluster)
	}
	assert.Positive(t, colored)
	assert.Positive(t, plain)
}

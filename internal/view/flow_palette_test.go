// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPaletteFromSkin(t *testing.T) {
	s := config.NewStyles()
	p := paletteFrom(s, map[string]string{"alpha": "dodgerblue", "bravo": ""})

	assert.Equal(t, s.Frame().Status.ErrorColor.Color(), p.Err)
	assert.Equal(t, s.Frame().Title.FgColor.Color(), p.Title)
	assert.Equal(t, tcell.ColorDodgerBlue.TrueColor(), p.Lanes["alpha"])
	assert.NotContains(t, p.Lanes, "bravo", "a cluster without a color is drawn in the body color")
	require.NotNil(t, p.Spark, "the sparklines are those of the charts")
	assert.Equal(t, "▁█·", string(p.Spark([]float64{0, 4, 0}, []bool{true, true, false}, 4)))
}

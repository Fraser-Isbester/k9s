// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tchart

import (
	"strings"
	"testing"

	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func screenOf(t *testing.T, g *Gauge, w, h int) []string {
	t.Helper()

	scr := tcell.NewSimulationScreen("")
	require.NoError(t, scr.Init())
	defer scr.Fini()
	scr.SetSize(w, h)
	g.SetRect(0, 0, w, h)
	g.Draw(scr)
	scr.Show()

	cells, _, _ := scr.GetContents()
	lines := make([]string, h)
	for y := range h {
		var sb strings.Builder
		for x := range w {
			c := cells[y*w+x]
			if len(c.Runes) == 0 || c.Runes[0] == 0 {
				sb.WriteRune(' ')
				continue
			}
			sb.WriteRune(c.Runes[0])
		}
		lines[y] = sb.String()
	}

	return lines
}

func TestGaugeCompactPrintsALine(t *testing.T) {
	g := NewGauge("pods")
	g.SetBorder(true)
	g.SetLegend(" Pods ")
	g.Add(48, 4)
	g.SetCompact(true)

	got := screenOf(t, g, 20, 4)

	assert.Equal(t, "┌──────────────────┐", got[0][:len("┌──────────────────┐")], "the border is kept")
	assert.Contains(t, got[1], "Pods")
	assert.Contains(t, got[1], "48⠔4")
	assert.Less(t, strings.Index(got[1], "Pods"), strings.Index(got[1], "48⠔4"), "legend then counts")
}

func TestGaugeCompactGivesUpItsBorderWhenBare(t *testing.T) {
	g := NewGauge("pods")
	g.SetBorder(true)
	g.SetLegend(" Pods ")
	g.Add(48, 4)
	g.SetCompact(true)
	g.SetBare(true)

	got := screenOf(t, g, 20, 2)

	assert.Contains(t, got[0], "Pods")
	assert.Contains(t, got[0], "48⠔4")
	assert.NotContains(t, got[0], "─")
	assert.Equal(t, strings.Repeat(" ", 20), got[1])
}

func TestGaugeCompactKeepsTheCountsOfALongName(t *testing.T) {
	g := NewGauge("pvc")
	g.SetLegend(" Persistentvolumeclaims ")
	g.Add(7, 0)
	g.SetCompact(true)
	g.SetBare(true)

	got := screenOf(t, g, 18, 1)

	assert.Contains(t, got[0], "7⠔0")
	assert.Contains(t, got[0], "…")
	assert.Contains(t, got[0], "claims")
}

func TestGaugeIsADialUnlessCompact(t *testing.T) {
	g := NewGauge("pods")
	g.SetBorder(true)
	g.SetLegend(" Pods ")
	g.Add(48, 4)

	got := screenOf(t, g, 20, 7)

	assert.NotContains(t, strings.Join(got, "\n"), "48⠔4", "digits are drawn as a dial")
	assert.Contains(t, strings.Join(got, "\n"), "Pods")
}

func TestSqueeze(t *testing.T) {
	uu := map[string]struct {
		in    string
		width int
		want  string
	}{
		"fits":  {in: "Pods", width: 4, want: "Pods"},
		"long":  {in: "Persistentvolumeclaims", width: 11, want: "Persi…laims"},
		"one":   {in: "Pods", width: 1, want: "…"},
		"none":  {in: "Pods", width: 0},
		"short": {in: "Pods", width: 3, want: "P…s"},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, squeeze(u.in, u.width))
		})
	}
}

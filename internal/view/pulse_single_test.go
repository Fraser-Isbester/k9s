// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// drawn is a screen as it reads, with a digest of how each row is painted.
func drawn(t *testing.T, p *Pulse, w, h int) string {
	t.Helper()

	scr := tcell.NewSimulationScreen("")
	require.NoError(t, scr.Init())
	defer scr.Fini()
	scr.SetSize(w, h)
	p.SetRect(0, 0, w, h)
	p.Draw(scr)
	scr.Show()

	cells, _, _ := scr.GetContents()
	var sb strings.Builder
	for y := range h {
		style := sha256.New()
		for x := range w {
			c := cells[y*w+x]
			r := ' '
			if len(c.Runes) > 0 && c.Runes[0] != 0 {
				r = c.Runes[0]
			}
			sb.WriteRune(r)
			fg, bg, attr := c.Style.Decompose()
			fmt.Fprintf(style, "%d,%d,%d;", fg, bg, attr)
		}
		sb.WriteString(" |" + hex.EncodeToString(style.Sum(nil))[:8] + "\n")
	}

	return sb.String()
}

// feed gives every gauge of the pulse a count, as a round of the model would.
func feed(p *Pulse) {
	for i, gvr := range model.PulseGVRs {
		if _, ok := p.charts[gvr]; ok {
			p.PulseChanged(model.HealthPoint{GVR: gvr, Total: 3 + i*7, Faults: i % 3})
		}
	}
}

// A pulse of a single cluster looks as it always did: the screens in testdata
// were captured before the pulse knew about fleets.
func TestPulseSingleClusterIsUnchanged(t *testing.T) {
	for _, sz := range []struct{ w, h int }{{200, 50}, {120, 35}, {80, 24}} {
		t.Run(fmt.Sprintf("%dx%d", sz.w, sz.h), func(t *testing.T) {
			e := newFleetApp(t, false, "alpha")
			require.NoError(t, e.app.Config.SetActiveNamespace("all"))
			p := NewPulse(client.PuGVR).(*Pulse)
			require.NoError(t, p.Init(context.WithValue(context.Background(), internal.KeyApp, e.app)))
			feed(p)

			got := drawn(t, p, sz.w, sz.h)

			path := filepath.Join("testdata", fmt.Sprintf("pulse_single_%dx%d.golden", sz.w, sz.h))
			if os.Getenv("UPDATE_GOLDEN") != "" {
				require.NoError(t, os.WriteFile(path, []byte(got), 0o600))
			}
			want, err := os.ReadFile(path)
			require.NoError(t, err)
			assert.Equal(t, string(want), got)
		})
	}
}

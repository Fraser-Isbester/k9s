// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"fmt"
	"hash/fnv"
	"slices"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/flow"
	"github.com/derailed/tcell/v2"
)

const (
	tickGap = 2  // blank columns kept between time labels
	tickMin = 16 // columns the ticks are at least apart
)

// bandPalette is where a band with no color of its own gets one.
var bandPalette = []tcell.Color{
	tcell.NewHexColor(0x4e79a7), tcell.NewHexColor(0xf28e2b), tcell.NewHexColor(0xe15759),
	tcell.NewHexColor(0x76b7b2), tcell.NewHexColor(0x59a14f), tcell.NewHexColor(0xedc948),
	tcell.NewHexColor(0xb07aa1), tcell.NewHexColor(0xff9da7), tcell.NewHexColor(0x9c755f),
	tcell.NewHexColor(0xbab0ac),
}

// bandColors gives each band the color of its key, and a band with none the
// first of the spare ones from where its key points, so that the same key gets
// the same color and no two bands share one while there are spare ones.
func (p *Palette) bandColors(bands []flow.Band) []tcell.Color {
	out := make([]tcell.Color, len(bands))
	used := map[tcell.Color]bool{}
	for i := range bands {
		if c, ok := p.Lanes[bands[i].Key]; ok {
			out[i] = c
			used[c] = true
		}
	}
	// In the order of the keys, not of the bands: which of two keys that point
	// at the same color keeps it must not change when the lanes are reordered.
	var spare []int
	for i := range bands {
		if _, ok := p.Lanes[bands[i].Key]; !ok {
			spare = append(spare, i)
		}
	}
	slices.SortStableFunc(spare, func(a, b int) int { return strings.Compare(bands[a].Key, bands[b].Key) })
	for _, i := range spare {
		h := fnv.New32a()
		_, _ = h.Write([]byte(bands[i].Key))
		start := int(h.Sum32() % uint32(len(bandPalette)))
		out[i] = bandPalette[start]
		for k := range bandPalette {
			if c := bandPalette[(start+k)%len(bandPalette)]; !used[c] {
				out[i] = c

				break
			}
		}
		used[out[i]] = true
	}

	return out
}

// tickSteps are the times between labels of the time axis worth having.
var tickSteps = []time.Duration{
	5 * time.Second, 10 * time.Second, 15 * time.Second, 30 * time.Second,
	time.Minute, 2 * time.Minute, 5 * time.Minute, 10 * time.Minute, 15 * time.Minute, 30 * time.Minute,
	time.Hour, 2 * time.Hour, 3 * time.Hour, 6 * time.Hour, 12 * time.Hour, 24 * time.Hour,
}

// ago is how long before now a tick is, as -15m.
func ago(d time.Duration) string {
	switch {
	case d%(24*time.Hour) == 0:
		return fmt.Sprintf("-%dd", d/(24*time.Hour))
	case d%time.Hour == 0:
		return fmt.Sprintf("-%dh", d/time.Hour)
	case d%time.Minute == 0:
		return fmt.Sprintf("-%dm", d/time.Minute)
	}

	return fmt.Sprintf("-%ds", d/time.Second)
}

// timeAxis writes "now" under the newest column, and going back from it the
// times at a regular interval that is the first of the steps to leave the
// labels room.
func (sv *splitView) timeAxis() {
	g := sv.g.plot
	st := sv.fg(sv.pal.Dim)
	y, n := sv.axis, g.Dx()
	const now = "now"
	left := n - len(now)
	sv.text(g.Min.X+left, y, now, st)

	step := sv.cols.Step
	if step <= 0 {
		return
	}
	every := tickSteps[len(tickSteps)-1]
	for _, d := range tickSteps {
		if int(d/step) >= tickMin {
			every = d

			break
		}
	}
	if every < step {
		return
	}
	for k := 1; ; k++ {
		c := n - 1 - int(time.Duration(k)*every/step)
		label := ago(time.Duration(k) * every)
		from := c - width(label)/2
		if from < 0 {
			return
		}
		if from+width(label)+tickGap <= left {
			sv.text(g.Min.X+from, y, label, st)
			left = from
		}
	}
}

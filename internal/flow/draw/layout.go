// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"github.com/derailed/k9s/internal/flow"
)

// Mode is how much a screen of a given size can show.
type Mode uint8

// Layouts.
const (
	Compact Mode = iota // bars only
	Normal              // pods, latency and trend
	Wide                // adds source and age, wraps pods, flows as a matrix
)

func (m Mode) String() string {
	switch m {
	case Normal:
		return "normal"
	case Wide:
		return "wide"
	default:
		return "compact"
	}
}

const (
	minNormalW = 100
	minWideW   = 180
	minWideH   = 50
	chrome     = 6 // border, header, flows header, status, one spare row
)

// LayoutFor picks the layout that fits a w x h screen.
func LayoutFor(s *flow.Snapshot, w, h int) Mode {
	switch {
	case w < minNormalW || h < chrome+2*len(s.Lanes):
		return Compact
	case w >= minWideW && h >= minWideH:
		return Wide
	}

	return Normal
}

// col is a column: x is its first cell, w its width. A zero width is hidden.
type col struct{ x, w int }

func (c col) end() int { return c.x + c.w }

// columns places every field of a lane row.
type columns struct {
	mark, name, bar, pct, rps, err, p50, p99, src, age, trend col
	// right is where the last used column ends.
	right int
	// podsFrom is where pod cells start.
	podsFrom int
}

const (
	markW  = 2
	nameGp = 2
	pctW   = 4
	rpsW   = 8
	errW   = 5
	latW   = 5
	srcW   = 16
	ageW   = 4
	minBar = 6
	maxBar = 36
)

// nameWidth is the cluster column: the longest name, within reason.
func nameWidth(s *flow.Snapshot, floor int) int {
	w := floor
	for i := range s.Lanes {
		w = max(w, width(displayName(&s.Lanes[i].Cluster)))
	}

	return min(w, 16)
}

// place lays the columns out inside cw cells starting at x0.
func place(m Mode, s *flow.Snapshot, x0, cw int) columns {
	var c columns
	nameW := min(nameWidth(s, 8), max(cw-markW, 0))
	if m == Compact {
		nameW = min(nameWidth(s, 4), max(cw-markW, 0))
	}
	x := x0
	c.mark = col{x, markW}
	x += markW
	c.name = col{x, nameW}
	x += nameW + nameGp
	c.bar.x = x
	end := x0 + cw

	if m == Compact {
		placeCompact(&c, end)
	} else {
		placeFull(&c, m, end)
	}
	c.podsFrom = c.bar.x

	return c
}

// placeCompact keeps the bar and adds numbers while a usable bar remains.
func placeCompact(c *columns, end int) {
	free := end - c.bar.x
	used := 0
	type opt struct {
		dst *col
		w   int
	}
	for _, o := range []opt{{&c.pct, pctW}, {&c.rps, rpsW}, {&c.err, errW}} {
		if free-used-(o.w+1) < minBar {
			break
		}
		o.dst.w = o.w
		used += o.w + 1
	}
	c.bar.w = min(max(free-used, 0), maxBar-6)
	x := c.bar.x + c.bar.w + 1
	for _, f := range []*col{&c.pct, &c.rps, &c.err} {
		if f.w == 0 {
			break
		}
		f.x = x
		x += f.w + 1
		c.right = f.end()
	}
	if c.right == 0 {
		c.right = c.bar.end()
	}
}

// placeFull gives the numbers their widths and splits what is left between
// the bar and the trend.
func placeFull(c *columns, m Mode, end int) {
	trendCap, barCap := 24, maxBar
	fixed := 1 + pctW + 2 + rpsW + 2 + errW + 2 + latW + 1 + latW + 2
	if m == Wide {
		trendCap, barCap = 40, maxBar+12
		fixed += srcW + 1 + ageW + 2
	}
	free := max(end-c.bar.x-fixed, 0)
	trend := min(trendCap, free/2)
	bar := min(free-trend, barCap)
	trend = min(free-bar, trendCap)
	if bar < minBar {
		bar, trend = minBar, 0
	}

	x := c.bar.x
	c.bar.w = bar
	x += bar + 1
	for _, f := range []struct {
		dst *col
		w   int
		gap int
	}{
		{&c.pct, pctW, 2}, {&c.rps, rpsW, 2}, {&c.err, errW, 2}, {&c.p50, latW, 1}, {&c.p99, latW, 2},
	} {
		*f.dst = col{x, f.w}
		x += f.w + f.gap
	}
	c.right = c.p99.end()
	if m == Wide {
		c.src = col{x, srcW}
		x += srcW + 1
		c.age = col{x, ageW}
		x += ageW + 2
		c.right = c.age.end()
	}
	c.trend = col{x, min(trend, max(end-x, 0))}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"fmt"
	"math"
	"time"

	"github.com/derailed/k9s/internal/flow"
)

const none = "–"

func known(m flow.Measure, f func(float64) string) string {
	if v, ok := m.Get(); ok {
		return f(v)
	}

	return none
}

// rate is requests per second, at most 6 columns.
func rate(v float64) string {
	switch {
	case v > 0 && v < 0.05:
		return "<0.1"
	case v < 1000:
		return fmt.Sprintf("%.1f", v)
	case v < 10000:
		return fmt.Sprintf("%.0f", v)
	case v < 1e6:
		return fmt.Sprintf("%.1fk", v/1000)
	}

	return fmt.Sprintf("%.1fM", v/1e6)
}

// cores is CPU in millicores, at most 8 columns.
func cores(m float64) string {
	switch {
	case m < 1000:
		return fmt.Sprintf("cpu %.0fm", m)
	case m < 10000:
		return fmt.Sprintf("cpu %.1fc", m/1000)
	}

	return fmt.Sprintf("cpu %.0fc", m/1000)
}

// percent is a 0..1 fraction as a whole percent.
func percent(f float64) string {
	p := f * 100
	if p > 0 && p < 0.5 {
		return "<1%"
	}

	return fmt.Sprintf("%.0f%%", p)
}

// errPercent keeps a decimal below 10% where 0.4% and 4% differ a lot.
func errPercent(f float64) string {
	p := f * 100
	switch {
	case p > 0 && p < 0.05:
		return "<0.1%"
	case p < 10:
		return fmt.Sprintf("%.1f%%", p)
	}

	return fmt.Sprintf("%.0f%%", p)
}

// millis is a latency in milliseconds, at most 5 columns. The unit and the
// decimals are picked by what the figure rounds to, not by what it is: 999.9
// is 1.00s, not a 1000ms that would lose its unit to the column.
func millis(ms float64) string {
	switch {
	case ms < 1:
		return "<1ms"
	case ms < 999.5:
		return fmt.Sprintf("%.0fms", ms)
	case ms < 9995:
		return fmt.Sprintf("%.2fs", ms/1000)
	case ms < 99950:
		return fmt.Sprintf("%.1fs", ms/1000)
	case ms >= 9999500:
		return ">9999"
	}

	return fmt.Sprintf("%.0fs", ms/1000)
}

// span is a duration the way intervals are configured: 5s, 1m.
func span(d time.Duration) string {
	switch {
	case d <= 0:
		return ""
	case d%time.Minute == 0:
		return fmt.Sprintf("%dm", d/time.Minute)
	case d%time.Second == 0:
		return fmt.Sprintf("%ds", d/time.Second)
	}

	return d.String()
}

// age is how old a lane's data is, in whole units.
func age(now, at time.Time) string {
	if at.IsZero() || now.IsZero() {
		return none
	}
	d := max(now.Sub(at), 0)
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d/time.Second))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d/time.Minute))
	}

	return fmt.Sprintf("%dh", int(d/time.Hour))
}

// plural writes n and noun, adding an s unless n is 1.
func plural(n int, noun string) string {
	if n == 1 {
		return fmt.Sprintf("%d %s", n, noun)
	}

	return fmt.Sprintf("%d %ss", n, noun)
}

func finite(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
}

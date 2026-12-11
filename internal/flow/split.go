// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import "time"

// Split is how a load divides between parts through time: clusters of a fleet,
// or workloads of a service.
//
// A band that did not exist yet is the caller's to word. Pass zeros when it is
// known to have carried nothing (a cluster that was not there: that is an
// observed zero), and the missing Measure when its reading could not be had.
type Split struct {
	Basis Basis
	End   time.Time     // time of the last column
	Step  time.Duration // time between columns
	// Cap is the columns the split has when it is full, when it is still
	// filling up and has fewer: a chart gives the columns the part of its width
	// that they are of Cap, so that the time of a column does not change as
	// they come. Zero or no more than Len is a full one.
	Cap   int
	Bands []Band // in the order they are shown, the first on top
}

// Band is one part of a Split.
type Band struct {
	Key, Label string
	// Values are the readings, oldest first and aligned across bands. A band
	// with fewer than the longest has its readings at the newest columns, and
	// is missing before them. Missing means not read, never zero.
	Values []Measure
	// Unread says why the band has no reading now, and is empty when it has one.
	Unread string
}

// Trend is where a band is heading.
type Trend uint8

// Trends. A change within the dead-band is flat.
const (
	TrendFlat Trend = iota
	TrendUp
	TrendDown
)

const (
	trendBack = 4   // columns before the newest that it is compared to
	trendDead = 0.1 // changes under this part of the band's peak are noise
)

// Len is the number of columns.
func (s *Split) Len() int {
	var n int
	for i := range s.Bands {
		n = max(n, len(s.Bands[i].Values))
	}

	return n
}

// at is the reading of column c when there are n columns.
func (b *Band) at(c, n int) Measure {
	if i := len(b.Values) - (n - c); i >= 0 && i < len(b.Values) {
		return b.Values[i]
	}

	return Measure{}
}

// Columns resamples the split to n columns of equal length, all bands aligned.
// Each column is the mean of the readings that fall in it, and one with no
// reading in it stays missing. The newest column is the newest reading alone.
// With fewer readings than columns they are repeated. End stays, and Step becomes the time each new column spans.
func (s *Split) Columns(n int) *Split {
	n = max(n, 0)
	l := s.Len()
	out := &Split{Basis: s.Basis, End: s.End, Step: s.Step, Bands: make([]Band, len(s.Bands))}
	if l > 0 && n > 0 {
		out.Step = s.Step * time.Duration(l) / time.Duration(n)
	}
	for i := range s.Bands {
		b := &s.Bands[i]
		vals := make([]Measure, n)
		for j := range vals {
			if j == n-1 && l > 0 {
				// Now is not averaged with what was before it: a band that
				// just stopped being read must not show a figure there.
				vals[j] = b.at(l-1, l)
				continue
			}
			lo := j * l / n
			hi := max((j+1)*l/n, lo+1)
			var sum float64
			var k int
			for c := lo; c < hi; c++ {
				if v, ok := b.at(c, l).Get(); ok {
					sum += v
					k++
				}
			}
			if k > 0 {
				vals[j] = Some(sum / float64(k))
			}
		}
		out.Bands[i] = Band{Key: b.Key, Label: b.Label, Unread: b.Unread, Values: vals}
	}

	return out
}

// Shares is the part of the load each band has in the newest column, 0..1,
// over the bands that have a reading in it. A band with none has no share, and
// none has one when what flows adds up to nothing.
func (s *Split) Shares() []Measure {
	l := s.Len()
	out := make([]Measure, len(s.Bands))
	var sum float64
	for i := range s.Bands {
		if v, ok := s.Bands[i].at(l-1, l).Get(); ok {
			sum += max(v, 0)
		}
	}
	if sum <= 0 {
		return out
	}
	for i := range s.Bands {
		if v, ok := s.Bands[i].at(l-1, l).Get(); ok {
			out[i] = Some(max(v, 0) / sum)
		}
	}

	return out
}

// Total adds the bands up, column by column. A column where a band was not
// read has no total: the sum of the others would look like load that went
// away.
func (s *Split) Total() Band {
	l := s.Len()
	out := Band{Key: "total", Label: "total", Values: make([]Measure, l)}
	for c := range l {
		var sum float64
		all := len(s.Bands) > 0
		for i := range s.Bands {
			v, ok := s.Bands[i].at(c, l).Get()
			if !ok {
				all = false
				break
			}
			sum += v
		}
		if all {
			out.Values[c] = Some(sum)
		}
	}

	return out
}

// Latest is the newest reading: missing when the band was not read then, even
// if it was before.
func (b *Band) Latest() Measure {
	if len(b.Values) == 0 {
		return Measure{}
	}

	return b.Values[len(b.Values)-1]
}

// Trend compares the newest reading with the mean of the columns before it:
// the tenth of the series, and at least 4. A change under a tenth of the
// band's peak is flat, so noise does not flap. A band with no reading now, or
// nothing before it to compare to, is flat.
func (b *Band) Trend() Trend {
	last, ok := b.Latest().Get()
	if !ok {
		return TrendFlat
	}
	var sum float64
	var k int
	for _, m := range b.Values[max(len(b.Values)-1-max(trendBack, len(b.Values)/10), 0) : len(b.Values)-1] {
		if v, ok := m.Get(); ok {
			sum += v
			k++
		}
	}
	if k == 0 {
		return TrendFlat
	}

	switch d := last - sum/float64(k); {
	case d > trendDead*b.peak():
		return TrendUp
	case d < -trendDead*b.peak():
		return TrendDown
	}

	return TrendFlat
}

// first is the oldest reading there is. What was not read before it says
// nothing of the band: it may have been serving, unseen.
func (b *Band) first() Measure {
	for _, m := range b.Values {
		if m.Known() {
			return m
		}
	}

	return Measure{}
}

func (b *Band) peak() float64 {
	var peak float64
	for _, m := range b.Values {
		if v, ok := m.Get(); ok {
			peak = max(peak, v)
		}
	}

	return peak
}

// Status is what a band is doing, read from its series alone.
type Status uint8

// Statuses. A band that is not read now is Steady: it has nothing to say.
const (
	StatusSteady   Status = iota
	StatusUp              // rising
	StatusDown            // falling
	StatusNew             // seen carrying nothing first, serving now
	StatusDraining        // falling, and under half its peak
	StatusDrained         // an observed zero now, after serving in the series
)

const drainBelow = 0.5 // of the peak

// Status says whether the band is new, draining or drained, else where it is
// heading. Falling and rising are Trend's, with its dead-band.
func (b *Band) Status() Status {
	last, ok := b.Latest().Get()
	if !ok {
		return StatusSteady
	}
	if first, ok := b.first().Get(); last > 0 && ok && first <= 0 {
		return StatusNew
	}
	if last <= 0 {
		if b.peak() > 0 {
			return StatusDrained
		}

		return StatusSteady
	}

	switch b.Trend() {
	case TrendUp:
		return StatusUp
	case TrendDown:
		if last < drainBelow*b.peak() {
			return StatusDraining
		}

		return StatusDown
	}

	return StatusSteady
}

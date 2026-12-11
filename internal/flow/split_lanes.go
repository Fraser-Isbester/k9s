// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

// SplitByCluster is how the load of the service divides between the clusters
// through time: a band for each lane, in the order of the lanes, keyed by the
// name of its cluster. It is pure, and what it makes can be drawn as it is.
//
// The chart keeps what it can't say apart from what it says, and so does the
// mapping. A column is a reading, or it is missing, which is "could not be
// read" and never zero; a zero is an observed one, "carries nothing". By the
// state of a lane now:
//
//   - Live, on the basis of the shares: its history, and its figure now.
//   - Live on another basis, such as the CPU proxy: its figures are not in the
//     unit of the chart, so none is drawn, in any column: the lane is unread
//     and says "other basis: cpu".
//   - Stale: what was read before it went stale stays, and the column of now
//     is missing: the figures it shows are old, and must not be drawn as the
//     reading of now. The model leaves a gap for each poll it did not read.
//     Stale on another basis is unread like a live one is.
//   - Down, Failed, Pending: missing now, with the state and why.
//   - NoData: depends on who has nothing to say. A source that answered and
//     holds no series of the service (Lane.NoSeries) says the service carries
//     nothing there: that is what a cluster does once it has drained, and what
//     one that never had the service does. It is a zero now and not unread, so
//     that a failover is seen as the load going to zero. A cluster that has no
//     source to ask, or whose service is not found, has said nothing: it is
//     missing now, and unread with its reason. The two are not told apart by
//     the words of the reason, but by the field.
//
// The newest column is always the reading of the lane now, whatever the last
// push to its history was: a lane that was settled down since may not have
// had a gap pushed yet. The columns before it are the history.
func (s *Snapshot) SplitByCluster() Split {
	out := Split{Basis: s.ShareBasis, End: s.At, Step: s.Interval, Cap: s.HistoryCap, Bands: make([]Band, len(s.Lanes))}
	for i := range s.Lanes {
		l := &s.Lanes[i]
		now, unread := s.reading(l)
		out.Bands[i] = Band{
			Key:    l.Cluster.Name,
			Label:  displayName(&l.Cluster),
			Values: bandValues(l.History, now, s.foreign(l)),
			Unread: unread,
		}
	}

	return out
}

// bandValues are the columns of a lane: its history with its reading of now at
// the end, or nothing but gaps of the same number when the history is not in
// the unit of the chart.
func bandValues(hist []Measure, now Measure, foreign bool) []Measure {
	vals := make([]Measure, max(len(hist), 1))
	if !foreign {
		copy(vals, hist)
	}
	vals[len(vals)-1] = now

	return vals
}

// foreign is true for a lane that has figures that are not in the unit of the
// chart. A lane with no readings does not say what its history is in.
func (s *Snapshot) foreign(l *Lane) bool {
	return l.State.HasData() && l.Basis != BasisNone && l.Basis != s.ShareBasis
}

// reading is the figure of the lane now, and why there is none.
func (s *Snapshot) reading(l *Lane) (now Measure, unread string) {
	switch l.State {
	case LaneLive:
		switch load := l.Load(); {
		case s.foreign(l):
			return Measure{}, otherBasis(l)
		case !load.Known():
			return Measure{}, "no reading"
		default:
			return load, ""
		}
	case LaneStale:
		if s.foreign(l) {
			return Measure{}, otherBasis(l)
		}
	case LaneNoData:
		// A zero of requests is not a zero of the load of another basis.
		if l.NoSeries && s.ShareBasis != BasisCPU {
			return Some(0), ""
		}
	case LaneDown, LaneFailed, LanePending:
	}

	return Measure{}, why(l)
}

func otherBasis(l *Lane) string { return "other basis: " + l.Basis.String() }

// why is the state of a lane that has no reading, and what is known of the cause.
func why(l *Lane) string {
	if l.Reason == "" {
		return l.State.String()
	}

	return l.State.String() + " · " + l.Reason
}

func displayName(c *ClusterRef) string {
	if c.Display != "" {
		return c.Display
	}

	return c.Name
}

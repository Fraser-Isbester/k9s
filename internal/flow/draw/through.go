// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"image"

	"github.com/derailed/k9s/internal/flow"
)

// throughMaxRows is the most rows of a lane when the screen has them to give.
const throughMaxRows = 8

// RenderThrough is Render with the lanes through time in place of the body:
// the frame, the title and the bottom line are the same, and the body is the
// chart of the lanes of s, one band to each, in the colors of the lanes. The
// cursor's lane is marked, and a click on a lane of the chart hits that lane
// with Pod -1. Pods are not drawn, and the pod of the cursor is not selected.
// It is a pure function of its arguments.
//
// The scale of the lanes is o.PerLane's. The selected lane is the cursor's, and
// is set here.
//
//nolint:gocritic // the palette is passed by value so RenderThrough is a pure function of its arguments
func RenderThrough(s *flow.Snapshot, c Cursor, w, h int, p Palette, o SplitOptions) (*Canvas, map[image.Point]Hit) {
	pn := newPen(w, h, p.baseStyle())
	if pn.c.W < 3 || pn.c.H < 3 {
		return pn.c, pn.hits
	}

	r := &renderer{pen: pn, s: s, p: p, mode: Normal, through: true, label: map[string]string{}}
	for i := range s.Lanes {
		r.label[s.Lanes[i].Cluster.Name] = displayName(&s.Lanes[i].Cluster)
	}
	r.cur = r.clamp(c)
	r.cur.Pod = -1
	r.frame()
	pn.clip = image.Rect(1, 1, w-1, h-1)
	r.x0, r.end = 1+lanePad, w-1-lanePad

	if len(s.Lanes) > 0 {
		o.Selected = s.Lanes[r.cur.Lane].Cluster.Name
	}
	o.MaxRows = throughMaxRows
	sp := s.SplitByCluster()
	for i := range sp.Bands {
		r.unread = append(r.unread, sp.Bands[i].Unread)
	}
	statusY := r.c.H - 2
	pn.split(image.Rect(r.x0, 1, r.end, statusY), &sp, o, &r.p)
	if statusY > 0 {
		r.status(statusY)
	}

	return pn.c, pn.hits
}

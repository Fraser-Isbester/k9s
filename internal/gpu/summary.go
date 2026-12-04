// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package gpu

import (
	"fmt"
	"strings"
)

// Summary is what the GPUs of the clusters add up to.
type Summary struct {
	// Alloc is the number of GPUs the scheduled pods ask for, Total the number
	// the nodes can allocate.
	Alloc, Total int
	// Devices is the number of GPUs listed.
	Devices int
	// Measured is the number of devices whose utilization is known, UtilSum
	// the sum of it.
	Measured int
	UtilSum  float64
	// Idle is the number of allocated devices that do nothing. It is only
	// worth telling if IdleKnown.
	Idle      int
	IdleKnown bool
}

// Summarize adds up the clusters that could be read.
func Summarize(invs ...Inventory) Summary {
	var s Summary
	for i := range invs {
		inv := &invs[i]
		if inv.Err != nil {
			continue
		}
		s.Alloc += inv.Alloc
		s.Total += inv.Total
		for j := range inv.Devices {
			d := &inv.Devices[j]
			s.Devices++
			if d.Have&gpuUtil != 0 {
				s.Measured++
				s.UtilSum += d.Util
			}
			switch d.Idle {
			case Idle:
				s.Idle++
				s.IdleKnown = true
			case NotIdle:
				if d.Pod != "" {
					s.IdleKnown = true
				}
			case IdleUnknown:
			}
		}
	}

	return s
}

// AvgUtil returns the mean utilization of the devices it is known of.
func (s Summary) AvgUtil() (float64, bool) {
	if s.Measured == 0 {
		return 0, false
	}

	return s.UtilSum / float64(s.Measured), true
}

// Text tells the summary in a few words: alloc 37/64 · util 41% · idle 9.
// What is not known is told so, never as a zero.
func (s Summary) Text() string {
	parts := []string{fmt.Sprintf("alloc %d/%d", s.Alloc, s.Total)}
	if u, ok := s.AvgUtil(); ok {
		parts = append(parts, fmt.Sprintf("util %.0f%%", u))
	} else {
		parts = append(parts, "util n/a")
	}
	if s.IdleKnown {
		parts = append(parts, fmt.Sprintf("idle %d", s.Idle))
	} else {
		parts = append(parts, "idle n/a")
	}

	return strings.Join(parts, " · ")
}

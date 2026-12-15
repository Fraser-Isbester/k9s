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
	// Faults is the number of devices with active hardware faults.
	Faults int
	// Stragglers is the number of devices flagged as topology-domain stragglers.
	Stragglers int
	// Zombies is the number of devices allocated to Running pods with near-zero utilization.
	Zombies int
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
			if len(d.Faults) > 0 {
				s.Faults++
			}
			if d.IsStraggler {
				s.Stragglers++
			}
			if d.IsZombie {
				s.Zombies++
			}
		}
	}

	return s
}

// AvgUtil returns the mean utilization of the devices it is known of.
func (s *Summary) AvgUtil() (float64, bool) {
	if s.Measured == 0 {
		return 0, false
	}

	return s.UtilSum / float64(s.Measured), true
}

// Text tells the summary in a few words: alloc 37/64 · util 41% · idle 9.
// When there are no GPUs it returns "no GPUs". When GPUs exist but no metrics
// have been measured it omits "util n/a" / "idle n/a" noise and shows
// "alloc X/Y · no metrics" (plus any faults, stragglers, or zombies).
func (s *Summary) Text() string {
	if s.Total == 0 {
		return "no GPUs"
	}

	parts := []string{fmt.Sprintf("alloc %d/%d", s.Alloc, s.Total)}
	if u, ok := s.AvgUtil(); ok {
		parts = append(parts, fmt.Sprintf("util %.0f%%", u))
		if s.IdleKnown {
			parts = append(parts, fmt.Sprintf("idle %d", s.Idle))
		} else {
			parts = append(parts, "idle n/a")
		}
	} else {
		parts = append(parts, "no metrics")
	}
	if s.Faults > 0 {
		parts = append(parts, pluralCount(s.Faults, "fault", "faults"))
	}
	if s.Stragglers > 0 {
		parts = append(parts, pluralCount(s.Stragglers, "straggler", "stragglers"))
	}
	if s.Zombies > 0 {
		parts = append(parts, pluralCount(s.Zombies, "zombie", "zombies"))
	}

	return strings.Join(parts, " · ")
}

func pluralCount(n int, singular, plural string) string {
	if n == 1 {
		return fmt.Sprintf("1 %s", singular)
	}

	return fmt.Sprintf("%d %s", n, plural)
}

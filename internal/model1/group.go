// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"slices"
	"strconv"
	"strings"
)

// AggFunc reduces what a column holds for one object on each cluster of a
// fleet to the one cell its group row shows. vals and present are indexed by
// cluster, in fleet order: present tells which clusters have the object, and
// what vals holds for the others is to be ignored.
type AggFunc func(vals []string, present []bool) string

// GroupSpec tells how the rows of the same object on several clusters are
// folded into one.
type GroupSpec struct {
	// Aggs reduces columns, by name. A column that has no reducer gets Default.
	Aggs map[string]AggFunc
	// Breakdown names a column whose value on each cluster is shown beside the
	// cluster's name, in a column of its own.
	Breakdown string
}

// GroupSpecer is optionally implemented by renderers that know how to fold
// their rows across clusters. h is the header of the renderer.
type GroupSpecer interface {
	GroupSpec(h Header) GroupSpec
}

// Reducers returns the reducers of the columns h has: naming a column the
// header lacks, a custom view may have dropped it, is not an error.
func (s GroupSpec) Reducers(h Header) map[string]AggFunc {
	out := make(map[string]AggFunc, len(s.Aggs))
	for name, f := range s.Aggs {
		if _, ok := h.IndexOf(name, true); ok {
			out[name] = f
		}
	}

	return out
}

// Unknown is what stands, in the values given to a reducer, for a cluster that
// has no rows to show yet or any more: it is not one that lacks the object. Its
// present flag is false, so reducers that add up ignore it, and Default shows it.
const Unknown = "?"

// none is what a cell shows when a cluster has no value for it.
const none = "-"

// Default is what a column without a reducer shows. It is the value if every
// cluster that has the object agrees on it. Else it is the value of each
// cluster, in fleet order, between bars: a dash stands for a cluster that has
// no value. Values are never added up unless a reducer says so.
func Default(vals []string, present []bool) string {
	var (
		first string
		seen  bool
		agree = true
	)
	for i, v := range vals {
		if !isPresent(present, i) {
			continue
		}
		if !seen {
			first, seen = v, true
			continue
		}
		if v != first {
			agree = false
		}
	}
	switch {
	case !seen:
		return ""
	case agree:
		return first
	}
	cc := make([]string, len(vals))
	for i, v := range vals {
		cc[i] = none
		switch {
		case isPresent(present, i) && v != "":
			cc[i] = v
		case !isPresent(present, i) && v == Unknown:
			cc[i] = Unknown
		}
	}

	return strings.Join(cc, "|")
}

// AggSame shows the value if every cluster that has the object agrees on it,
// else the distinct values, in the order they are first seen.
func AggSame(vals []string, present []bool) string {
	var out []string
	for i, v := range vals {
		if isPresent(present, i) && v != "" && !slices.Contains(out, v) {
			out = append(out, v)
		}
	}

	return strings.Join(out, "|")
}

// AggSum adds up the numbers of the clusters. A value that is not a number is
// left to Default.
func AggSum(vals []string, present []bool) string {
	var sum int64
	for i, v := range vals {
		if !isPresent(present, i) {
			continue
		}
		n, err := strconv.ParseInt(strings.TrimSpace(v), 10, 64)
		if err != nil {
			return Default(vals, present)
		}
		sum += n
	}

	return strconv.FormatInt(sum, 10) + unknownMark(vals, present)
}

// AggSumRatio adds up the ratios of the clusters: 2/3 and 1/1 give 3/4. A
// value that is not a ratio is left to Default.
func AggSumRatio(vals []string, present []bool) string {
	var num, den int64
	for i, v := range vals {
		if !isPresent(present, i) {
			continue
		}
		a, b, ok := strings.Cut(strings.TrimSpace(v), "/")
		if !ok {
			return Default(vals, present)
		}
		n, err1 := strconv.ParseInt(a, 10, 64)
		d, err2 := strconv.ParseInt(b, 10, 64)
		if err1 != nil || err2 != nil {
			return Default(vals, present)
		}
		num, den = num+n, den+d
	}

	return strconv.FormatInt(num, 10) + "/" + strconv.FormatInt(den, 10) + unknownMark(vals, present)
}

// AggUnion merges lists, whose items are separated by commas, into one that
// holds each item once, in the order they are first seen.
func AggUnion(vals []string, present []bool) string {
	var out []string
	for i, v := range vals {
		if !isPresent(present, i) {
			continue
		}
		for _, it := range strings.Split(v, ",") {
			if it = strings.TrimSpace(it); it != "" && !slices.Contains(out, it) {
				out = append(out, it)
			}
		}
	}

	return strings.Join(out, ",")
}

// AggNonEmpty shows the first value that is not blank, in fleet order.
func AggNonEmpty(vals []string, present []bool) string {
	for i, v := range vals {
		if isPresent(present, i) && strings.TrimSpace(v) != "" {
			return v
		}
	}

	return ""
}

func isPresent(present []bool, i int) bool {
	return i < len(present) && present[i]
}

// unknownMark is what follows a total that leaves out a cluster that has no rows
// to show: the total is not of all of them.
func unknownMark(vals []string, present []bool) string {
	for i, v := range vals {
		if v == Unknown && !isPresent(present, i) {
			return Unknown
		}
	}

	return ""
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import "fmt"

// ClusterRefColName is what a resource's own CLUSTER column is called in a
// table merged across a fleet, so it can't be mistaken for the fleet's cluster
// column.
const ClusterRefColName = "CLUSTER-REF"

// UnionHeaders returns the header that holds every column of the headers given,
// in first seen order, and where each column of each header goes in it. A column
// a header lacks is left blank by whoever fills the rows. Columns are matched
// by name, the n-th column of a name in a header with the n-th of that name in
// another. A column named CLUSTER is that of the resource itself, and is
// renamed ClusterRefColName.
//
// AGE is kept the last column of the union when it is that of every header
// having one, as columns only some headers have must not end up behind it.
func UnionHeaders(hh []Header) (union Header, dst [][]int) {
	var (
		index = make(map[string]int)
		maps  = make([][]int, len(hh))
	)
	for k, h := range hh {
		maps[k] = make([]int, len(h))
		seen := make(map[string]int, len(h))
		for i, c := range h {
			if c.Name == ClusterColName {
				c.Name = ClusterRefColName
			}
			occ := seen[c.Name]
			seen[c.Name]++
			key := fmt.Sprintf("%s#%d", c.Name, occ)
			idx, ok := index[key]
			if !ok {
				idx = len(union)
				index[key] = idx
				union = append(union, c)
			}
			maps[k][i] = idx
		}
	}

	return ageLast(union, maps, hh)
}

// ClusterColPos tells where the cluster column goes in the union of the headers
// given. want is what the view setting says: an index, or negative if it says
// nothing. By default the column goes before AGE, or last if there is none, so
// that what names an object starts its row. It never lands behind an AGE column
// that ends the union.
func ClusterColPos(union Header, hh []Header, want int) int {
	ai, hasAge := union.IndexOf(ageCol, true)
	pos := len(union)
	if want < 0 {
		if hasAge {
			pos = ai
		}

		return pos
	}
	pos = min(want, len(union))
	if hasAge && ai == len(union)-1 && AgeIsLast(hh) {
		pos = min(pos, ai)
	}

	return pos
}

// WithClusterCol returns the header of a merged table: the union of the headers
// given with the column col added where ClusterColPos says, which pos is. The
// columns of dst are moved along.
func WithClusterCol(union Header, dst [][]int, hh []Header, want int, col HeaderColumn) (hdr Header, pos int) {
	pos = ClusterColPos(union, hh, want)
	hdr = make(Header, 0, len(union)+1)
	hdr = append(hdr, union[:pos]...)
	hdr = append(hdr, col)
	hdr = append(hdr, union[pos:]...)

	for _, m := range dst {
		for i, idx := range m {
			if idx >= pos {
				m[i] = idx + 1
			}
		}
	}

	return hdr, pos
}

// AgeIsLast returns true if every header that has an AGE column ends with it.
func AgeIsLast(hh []Header) bool {
	for _, h := range hh {
		if i, ok := h.IndexOf(ageCol, true); ok && i != len(h)-1 {
			return false
		}
	}

	return true
}

// ageLast moves the age to the end, and the columns that map to it with it.
func ageLast(h Header, maps [][]int, hh []Header) (out Header, dst [][]int) {
	ai, ok := h.IndexOf(ageCol, true)
	if !ok || ai == len(h)-1 || !AgeIsLast(hh) {
		return h, maps
	}
	perm := make([]int, len(h))
	out = make(Header, 0, len(h))
	for i, c := range h {
		if i == ai {
			continue
		}
		perm[i] = len(out)
		out = append(out, c)
	}
	perm[ai] = len(out)
	out = append(out, h[ai])
	for _, m := range maps {
		for i, idx := range m {
			m[i] = perm[idx]
		}
	}

	return out, maps
}

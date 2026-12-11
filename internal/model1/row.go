// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"time"

	"k8s.io/apimachinery/pkg/util/duration"
)

// Row represents a collection of columns.
type Row struct {
	ID     string
	Fields Fields
	Age    time.Time
	// Cluster names the cluster the row comes from. It is only set on rows of a
	// table merged across a fleet, where ID is cluster qualified.
	Cluster string
}

// NewRow returns a new row with initialized fields.
func NewRow(size int) Row {
	return Row{Fields: make([]string, size)}
}

// Labelize returns a new row based on labels.
func (r Row) Labelize(cols []int, labelCol int, labels []string) Row {
	out := NewRow(len(cols) + len(labels))
	out.ID = r.ID
	out.Age = r.Age
	out.Cluster = r.Cluster
	for _, col := range cols {
		out.Fields = append(out.Fields, r.Fields[col])
	}
	m := labelize(r.Fields[labelCol])
	for _, label := range labels {
		out.Fields = append(out.Fields, m[label])
	}

	return out
}

// Customize returns a row subset based on given col indices.
func (r Row) Customize(cols []int) Row {
	out := NewRow(len(cols))
	r.Fields.Customize(cols, out.Fields)
	out.ID = r.ID
	out.Age = r.Age
	out.Cluster = r.Cluster

	return out
}

// Diff returns true if row differ or false otherwise.
func (r Row) Diff(ro Row, ageCol int) bool {
	if r.ID != ro.ID {
		return true
	}
	return r.Fields.Diff(ro.Fields, ageCol)
}

// Clone copies a row.
func (r Row) Clone() Row {
	return Row{
		ID:      r.ID,
		Fields:  r.Fields.Clone(),
		Age:     r.Age,
		Cluster: r.Cluster,
	}
}

// Len returns the length of the row.
func (r Row) Len() int {
	return len(r.Fields)
}

// CreationTimestamp returns the raw creation timestamp of the row's object,
// used by the UI to format AGE at paint time for visible rows only.
func (r Row) CreationTimestamp() time.Time {
	return r.Age
}

// FormatAge formats the row's age relative to now. Returns "" if Age is zero.
func (r Row) FormatAge(now time.Time) string {
	if r.Age.IsZero() {
		return ""
	}
	d := now.Sub(r.Age)
	if d < 0 {
		d = 0
	}

	return FormatDuration(d)
}

// FormatDuration formats a duration for paint-time AGE cells as the renderers
// do when they render a row (e.g., "0s", "45s", "90s", "3m10s", "125m", "4d"),
// so that an age reads the same whether it was rendered or painted, and fits
// the column the rendered ages measured.
func FormatDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}

	return duration.HumanDuration(d)
}

// ----------------------------------------------------------------------------

// RowSorter sorts rows.
type RowSorter struct {
	Rows       Rows
	Index      int
	IsNumber   bool
	IsDuration bool
	IsCapacity bool
	Asc        bool
	// ClusterCol is the index of the cluster column of merged rows, -1 if there
	// is none. A merged table leads with it, hence the default.
	ClusterCol int
}

func (s RowSorter) Len() int {
	return len(s.Rows)
}

func (s RowSorter) Swap(i, j int) {
	s.Rows[i], s.Rows[j] = s.Rows[j], s.Rows[i]
}

func (s RowSorter) Less(i, j int) bool {
	v1, v2 := s.Rows[i].Fields[s.Index], s.Rows[j].Fields[s.Index]
	less := lessValues(s.IsNumber, s.IsDuration, s.IsCapacity, s.ClusterCol, &s.Rows[i], &s.Rows[j], v1, v2)
	if s.Asc {
		return less
	}
	return !less
}

// ----------------------------------------------------------------------------
// Helpers...

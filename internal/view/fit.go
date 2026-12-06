// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"github.com/derailed/k9s/internal/model1"
	"github.com/mattn/go-runewidth"
)

// fitColumns leaves out the columns of order that don't fit the width, the
// first of them first, if it is known. It measures every cell of the table.
func fitColumns(data *model1.TableData, width int, order []string) {
	hdr := data.Header()
	for _, name := range order {
		if i, ok := hdr.IndexOf(name, true); ok {
			hdr[i].Hide = false
		}
	}
	if width <= 0 {
		return
	}

	widths := columnWidths(data)
	total := 0
	for i := range hdr {
		total += widths[i]
	}
	for _, name := range order {
		if total <= width {
			return
		}
		if i, ok := hdr.IndexOf(name, true); ok {
			hdr[i].Hide = true
			total -= widths[i]
		}
	}
}

// columnWidths measures the columns of a table: a column is as wide as its
// widest cell, the sort arrow and a gap.
func columnWidths(data *model1.TableData) []int {
	hdr := data.Header()
	widths := make([]int, len(hdr))
	for i := range hdr {
		widths[i] = runewidth.StringWidth(hdr[i].Name) + 2
	}
	data.RowsRange(func(_ int, re model1.RowEvent) bool {
		for i, f := range re.Row.Fields {
			if i >= len(hdr) {
				break
			}
			if f == "" && hdr[i].Decorator != nil {
				f = hdr[i].Decorator(f)
			}
			widths[i] = max(widths[i], runewidth.StringWidth(f)+1)
		}

		return true
	})

	return widths
}

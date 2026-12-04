// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1_test

import (
	"sync"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
)

var benchSizes = []struct {
	name string
	n    int
}{{"10k", 10_000}, {"30k", 30_000}}

type benchRows struct {
	header model1.Header
	rows   model1.Rows
}

var (
	benchRowsMx    sync.Mutex
	benchRowsCache = map[int]*benchRows{}
)

// podRows renders n generated pods once and shares the rows between
// benchmarks. Benchmarks must not modify them.
func podRows(tb testing.TB, n int) *benchRows {
	tb.Helper()

	benchRowsMx.Lock()
	defer benchRowsMx.Unlock()

	if br, ok := benchRowsCache[n]; ok {
		return br
	}
	r := render.NewPod()
	pods := fakecluster.GenPods(n, 20, 1)
	rows := make(model1.Rows, len(pods))
	for i, p := range pods {
		if err := r.Render(&render.PodWithMetrics{Raw: p}, "", &rows[i]); err != nil {
			tb.Fatal(err)
		}
	}
	br := &benchRows{header: r.Header(""), rows: rows}
	benchRowsCache[n] = br

	return br
}

// variant returns the rows with every step-th one changed.
func variant(rows model1.Rows, step int) model1.Rows {
	out := make(model1.Rows, len(rows))
	copy(out, rows)
	for i := 0; i < len(out); i += step {
		ff := out[i].Fields.Clone()
		ff[6] += "1"
		out[i].Fields = ff
	}

	return out
}

func newBenchTable(br *benchRows, rows model1.Rows) *model1.TableData {
	td := model1.NewTableData(client.PodGVR)
	td.SetHeader(client.NamespaceAll, br.header)
	td.Update(rows)

	return td
}

func BenchmarkTableDataUpdate(b *testing.B) {
	for _, sz := range benchSizes {
		br := podRows(b, sz.n)
		cases := []struct {
			name string
			next model1.Rows
		}{
			{"same", br.rows},
			{"1pct", variant(br.rows, 100)},
			{"all", variant(br.rows, 1)},
		}
		for _, c := range cases {
			b.Run(sz.name+"/"+c.name, func(b *testing.B) {
				td := newBenchTable(br, br.rows)
				b.ReportAllocs()
				b.ResetTimer()
				for i := range b.N {
					if i%2 == 0 {
						td.Update(c.next)
					} else {
						td.Update(br.rows)
					}
				}
			})
		}
	}
}

func BenchmarkTableDataClone(b *testing.B) {
	for _, sz := range benchSizes {
		br := podRows(b, sz.n)
		td := newBenchTable(br, br.rows)
		b.Run(sz.name, func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				_ = td.Clone()
			}
		})
	}
}

func BenchmarkRowEventsSort(b *testing.B) {
	cols := map[string]string{"name": "NAME", "age": "AGE", "cpu": "CPU"}
	for _, col := range []string{"name", "age", "cpu"} {
		for _, sz := range benchSizes {
			br := podRows(b, sz.n)
			td := newBenchTable(br, br.rows)
			b.Run(col+"/"+sz.name, func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					b.StopTimer()
					cl := td.Clone()
					b.StartTimer()
					cl.Sort(model1.SortColumn{Name: cols[col], ASC: true})
				}
			})
		}
	}
}

func BenchmarkTableDataFilter(b *testing.B) {
	br := podRows(b, 10_000)
	td := newBenchTable(br, br.rows)
	for name, f := range map[string]string{"rx": "app-00[0-9]7", "fuzzy": "-f app-0012", "inverse": "!app-001"} {
		b.Run(name+"/10k", func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				_ = td.Filter(model1.FilterOpts{Filter: f})
			}
		})
	}
}

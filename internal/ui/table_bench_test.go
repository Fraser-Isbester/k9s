// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/ui"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

// benchModel is a Tabular model serving a fixed table of pods. Touch changes
// one row, the way a pod update does.
type benchModel struct {
	mx   sync.Mutex
	data *model1.TableData
}

var _ ui.Tabular = (*benchModel)(nil)

func newBenchModel(tb testing.TB, n int) *benchModel {
	tb.Helper()

	r := render.NewPod()
	pods := fakecluster.GenPods(n, 20, 1)
	rows := make(model1.Rows, len(pods))
	for i, p := range pods {
		require.NoError(tb, r.Render(&render.PodWithMetrics{Raw: p}, "", &rows[i]))
	}
	td := model1.NewTableData(client.PodGVR)
	td.SetHeader(client.NamespaceAll, r.Header(""))
	td.Update(rows)

	return &benchModel{data: td}
}

// Touch bumps the restart count of the i-th row.
func (m *benchModel) Touch(i int) string {
	m.mx.Lock()
	defer m.mx.Unlock()

	idx := (i * 7919) % m.data.RowCount()
	re, _ := m.data.RowAt(idx)
	ff := re.Row.Fields.Clone()
	ff[6] += "1"
	re.Row.Fields = ff
	m.data.SetRow(idx, &re)

	return re.Row.ID
}

func (m *benchModel) Peek() *model1.TableData {
	m.mx.Lock()
	defer m.mx.Unlock()

	return m.data.Clone()
}

func (*benchModel) SetViewSetting(context.Context, *config.ViewSetting) {}
func (*benchModel) SetInstance(string)                                  {}
func (*benchModel) SetLabelSelector(labels.Selector)                    {}
func (*benchModel) GetLabelSelector() labels.Selector                   { return nil }
func (*benchModel) Empty() bool                                         { return false }
func (m *benchModel) RowCount() int                                     { return m.data.RowCount() }
func (*benchModel) HasMetrics() bool                                    { return false }
func (*benchModel) Refresh(context.Context) error                       { return nil }
func (*benchModel) ClusterWide() bool                                   { return true }
func (*benchModel) GetNamespace() string                                { return client.NamespaceAll }
func (*benchModel) SetNamespace(string)                                 {}
func (*benchModel) ToggleToast()                                        {}
func (*benchModel) AddListener(model.TableListener)                     {}
func (*benchModel) RemoveListener(model.TableListener)                  {}
func (*benchModel) Watch(context.Context) error                         { return nil }
func (*benchModel) Get(context.Context, string) (runtime.Object, error) { return nil, nil }
func (*benchModel) InNamespace(string) bool                             { return true }
func (*benchModel) SetRefreshRate(time.Duration)                        {}

func (*benchModel) Delete(context.Context, string, *metav1.DeletionPropagation, dao.Grace) error {
	return nil
}

func (*benchModel) Describe(context.Context, string) (string, error) { return "", nil }
func (*benchModel) ToYAML(context.Context, string) (string, error)   { return "", nil }

func newBenchTable(tb testing.TB, n int) (*ui.Table, *benchModel) {
	tb.Helper()

	m := newBenchModel(tb, n)
	v := ui.NewTable(client.PodGVR)
	v.Init(makeContext())
	v.SetModel(m)
	v.SetRect(0, 0, 120, 35)
	v.Refresh()

	return v, m
}

var benchTableSizes = []struct {
	name string
	n    int
}{{"10k", 10_000}, {"30k", 30_000}}

func BenchmarkTableUpdateUI(b *testing.B) {
	for _, sz := range benchTableSizes {
		b.Run(sz.name+"/steady", func(b *testing.B) {
			v, _ := newBenchTable(b, sz.n)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				v.Refresh()
			}
		})
		b.Run(sz.name+"/1change", func(b *testing.B) {
			v, m := newBenchTable(b, sz.n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				b.StopTimer()
				m.Touch(i)
				b.StartTimer()
				v.Refresh()
			}
		})
		b.Run(sz.name+"/sortcol", func(b *testing.B) {
			v, _ := newBenchTable(b, sz.n)
			cols := []string{"NAME", "RESTARTS", "AGE", "STATUS"}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v.SetSortCol(cols[i%len(cols)], i%2 == 0)
				v.Refresh()
			}
		})
		b.Run(sz.name+"/filterkey", func(b *testing.B) {
			v, _ := newBenchTable(b, sz.n)
			filters := []string{"app-0", "app-00", "app-001", "app-0012"}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v.CmdBuff().SetText(filters[i%len(filters)], "", true)
				v.Refresh()
			}
		})
	}
}

// BenchmarkTableApply follows the change of one row, the way a table does as
// the model publishes it, and draws.
func BenchmarkTableApply(b *testing.B) {
	for _, sz := range benchTableSizes {
		b.Run(sz.name, func(b *testing.B) {
			v, m := newBenchTable(b, sz.n)
			scr := tcell.NewSimulationScreen("UTF-8")
			require.NoError(b, scr.Init())
			scr.SetSize(120, 35)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				b.StopTimer()
				id := m.Touch(i)
				data := m.Peek()
				b.StartTimer()
				v.ShowData(data, model.TableChange{Changed: []string{id}})
				v.Draw(scr)
			}
		})
	}
}

func BenchmarkTableDraw(b *testing.B) {
	for _, sz := range benchTableSizes {
		b.Run(sz.name, func(b *testing.B) {
			v, _ := newBenchTable(b, sz.n)
			scr := tcell.NewSimulationScreen("UTF-8")
			require.NoError(b, scr.Init())
			scr.SetSize(120, 35)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				v.Draw(scr)
			}
		})
	}
}

// BenchmarkTableJump moves the selection from one end of the table to the other
// and draws.
func BenchmarkTableJump(b *testing.B) {
	for _, sz := range benchTableSizes {
		b.Run(sz.name, func(b *testing.B) {
			v, _ := newBenchTable(b, sz.n)
			scr := tcell.NewSimulationScreen("UTF-8")
			require.NoError(b, scr.Init())
			scr.SetSize(120, 35)
			keys := []tcell.Key{tcell.KeyEnd, tcell.KeyHome, tcell.KeyPgDn, tcell.KeyDown}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				v.InputHandler()(tcell.NewEventKey(keys[i%len(keys)], 0, tcell.ModNone), func(tview.Primitive) {})
				v.Draw(scr)
			}
		})
	}
}

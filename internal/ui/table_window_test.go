// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui

import (
	"context"
	"fmt"
	"math/rand"
	"strconv"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tcell/v2"
	"github.com/derailed/tview"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

// winModel is a model that serves the data it is given.
type winModel struct{ data *model1.TableData }

var _ Tabular = (*winModel)(nil)

func (*winModel) SetViewSetting(context.Context, *config.ViewSetting) {}
func (*winModel) SetInstance(string)                                  {}
func (*winModel) SetLabelSelector(labels.Selector)                    {}
func (*winModel) GetLabelSelector() labels.Selector                   { return nil }
func (*winModel) Empty() bool                                         { return false }
func (m *winModel) RowCount() int                                     { return m.data.RowCount() }
func (*winModel) HasMetrics() bool                                    { return false }
func (m *winModel) Peek() *model1.TableData                           { return m.data.Fork() }
func (*winModel) Refresh(context.Context) error                       { return nil }
func (*winModel) ClusterWide() bool                                   { return true }
func (*winModel) GetNamespace() string                                { return client.NamespaceAll }
func (*winModel) SetNamespace(string)                                 {}
func (*winModel) ToggleToast()                                        {}
func (*winModel) AddListener(model.TableListener)                     {}
func (*winModel) RemoveListener(model.TableListener)                  {}
func (*winModel) Watch(context.Context) error                         { return nil }
func (*winModel) Get(context.Context, string) (runtime.Object, error) { return nil, nil }
func (*winModel) InNamespace(string) bool                             { return true }
func (*winModel) SetRefreshRate(time.Duration)                        {}
func (*winModel) Describe(context.Context, string) (string, error)    { return "", nil }
func (*winModel) ToYAML(context.Context, string) (string, error)      { return "", nil }
func (*winModel) Delete(context.Context, string, *metav1.DeletionPropagation, dao.Grace) error {
	return nil
}

func winHeader() model1.Header {
	return model1.Header{
		{Name: "NAMESPACE"},
		{Name: "NAME"},
		{Name: "STATUS"},
		{Name: "RESTARTS", Attrs: model1.Attrs{MX: true, Align: tview.AlignRight}},
		{Name: "NODE", Attrs: model1.Attrs{Wide: true}},
		{Name: "AGE", Attrs: model1.Attrs{Time: true}},
	}
}

func winRow(i int, rnd *rand.Rand) model1.Row {
	ns := fmt.Sprintf("ns-%d", i%3)
	name := fmt.Sprintf("app-%04d", i)
	age := time.Now().Add(-time.Duration(rnd.Intn(100000)+1) * time.Second)
	if rnd.Intn(40) == 0 {
		age = time.Time{}
	}
	status := []string{"Running", "Pending", "Failed"}[rnd.Intn(3)]

	return model1.Row{
		ID:     ns + "/" + name,
		Fields: model1.Fields{ns, name, status, strconv.Itoa(rnd.Intn(500)), "node-" + strconv.Itoa(rnd.Intn(9)), "5m"},
		Age:    age,
	}
}

func newWinTable(t *testing.T, m *winModel, w, h int) *Table {
	t.Helper()

	v := NewTable(client.PodGVR)
	ctx := context.WithValue(context.Background(), internal.KeyStyles, config.NewStyles())
	ctx = context.WithValue(ctx, internal.KeyViewConfig, config.NewCustomView())
	v.Init(ctx)
	v.SetModel(m)
	v.SetRect(0, 0, w, h)

	return v
}

// shown returns what the table shows: the rows from the first on screen, cell by cell.
func shown(t *testing.T, v *Table, off int) [][3]string {
	t.Helper()

	v.build(off, off+v.innerRows()+1)
	var out [][3]string
	for r := off; r < min(off+v.innerRows(), v.GetRowCount()); r++ {
		for c := range v.GetColumnCount() {
			cell := v.GetCell(r, c)
			ref, _ := cell.GetReference().(string)
			out = append(out, [3]string{cell.Text, strconv.FormatInt(int64(cell.Color), 16), ref})
		}
	}

	return out
}

func TestIncrementalEqualsRebuild(t *testing.T) {
	old := eagerRows
	eagerRows = 0
	t.Cleanup(func() { eagerRows = old })

	for seed := range int64(6) {
		t.Run(strconv.FormatInt(seed, 10), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed)) //nolint:gosec // reproducible.
			master := model1.NewTableData(client.PodGVR)
			master.SetHeader(client.NamespaceAll, winHeader())
			rows := make(model1.Rows, 0, 400)
			next := 0
			for ; next < 300; next++ {
				rows = append(rows, winRow(next, rnd))
			}
			master.UpdateAt(rows, time.Now(), 0)
			m := &winModel{data: master}

			inc := newWinTable(t, m, 100, 20)
			inc.ShowData(m.Peek(), model.TableChange{Reset: true})
			inc.Select(1, 0)

			sorts := []string{"NAME", "AGE", "RESTARTS", "STATUS", "NAMESPACE"}
			filters := []string{"", "app-00", "!app-00", "ns-1", "-f app1", "(fail|pend)", "-l app=x", "["}
			for step := range 120 {
				var chg model.TableChange
				switch op := rnd.Intn(10); op {
				case 0, 1: // add
					n := 1 + rnd.Intn(5)
					for range n {
						rows = append(rows, winRow(next, rnd))
						next++
					}
				case 2, 3, 4: // update
					for range 1 + rnd.Intn(8) {
						i := rnd.Intn(len(rows))
						rows[i] = winRow(rowNum(rows[i].ID), rnd)
					}
				case 5, 6: // delete
					for range 1 + rnd.Intn(4) {
						if len(rows) > 5 {
							i := rnd.Intn(len(rows))
							rows = append(rows[:i:i], rows[i+1:]...)
						}
					}
				case 7:
					inc.SetSortCol(sorts[rnd.Intn(len(sorts))], rnd.Intn(2) == 0)
				case 8:
					inc.CmdBuff().SetText(filters[rnd.Intn(len(filters))], "", true)
				case 9:
					if rnd.Intn(3) == 0 {
						inc.wide = !inc.wide
						chg.Reset = true
					} else if id, ok := inc.rowIDAt(1 + rnd.Intn(max(1, len(inc.view.order.ids)))); ok {
						inc.toggleMarkOf(id)
					}
				}
				if rnd.Intn(8) == 0 {
					inc.SetRect(0, 0, 80+rnd.Intn(60), 10+rnd.Intn(30))
				}
				if rnd.Intn(3) == 0 {
					inc.Select(1+rnd.Intn(max(1, len(inc.view.order.ids))), 0)
				}
				changed, deleted := master.UpdateAt(append(model1.Rows(nil), rows...), time.Now(), 0)
				chg.Changed, chg.Deleted = changed, deleted
				m.data = master
				inc.ShowData(m.Peek(), chg)

				ref := newWinTable(t, m, 0, 0)
				ref.SetRect(inc.GetRect())
				ref.wide = inc.wide
				ref.setSortCol(inc.getSortCol())
				ref.CmdBuff().SetText(inc.CmdBuff().GetText(), "", true)
				for id := range inc.marks {
					ref.marks.Insert(id)
				}
				ref.ShowData(m.Peek(), model.TableChange{Reset: true})

				msg := fmt.Sprintf("seed %d step %d", seed, step)
				require.Equal(t, ref.view.order.ids, inc.view.order.ids, msg)
				require.Equal(t, ref.view.pads, inc.view.pads, msg)
				require.Equal(t, ref.GetRowCount(), inc.GetRowCount(), msg)
				require.Equal(t, ref.GetColumnCount(), inc.GetColumnCount(), msg)

				sel, _ := inc.GetSelection()
				ref.Select(sel, 0)
				off, _ := inc.GetOffset()
				ref.SetOffset(off, 0)
				assert.Equal(t, shown(t, ref, off+1), shown(t, inc, off+1), msg)
				assert.Equal(t, ref.GetSelectedItem(), inc.GetSelectedItem(), msg)
				if step == 119 {
					assert.Less(t, inc.view.rebuilds, 70, "most changes are followed, not rearranged")
				}
				assert.ElementsMatch(t, ref.GetSelectedItems(), inc.GetSelectedItems(), msg)
			}
		})
	}
}

func rowNum(id string) int {
	n, _ := strconv.Atoi(id[len(id)-4:])

	return n
}

func TestSelectionFollowsRow(t *testing.T) {
	old := eagerRows
	eagerRows = 0
	t.Cleanup(func() { eagerRows = old })

	rnd := rand.New(rand.NewSource(1)) //nolint:gosec // reproducible.
	master := model1.NewTableData(client.PodGVR)
	master.SetHeader(client.NamespaceAll, winHeader())
	rows := make(model1.Rows, 0, 200)
	for i := range 200 {
		r := winRow(i, rnd)
		r.Age = time.Now().Add(-time.Duration(i+1) * time.Hour)
		rows = append(rows, r)
	}
	master.UpdateAt(rows, time.Now(), 0)
	m := &winModel{data: master}
	v := newWinTable(t, m, 100, 20)
	v.SetSortCol("NAME", true)
	v.ShowData(m.Peek(), model.TableChange{Reset: true})
	v.Select(50, 0)
	picked := v.GetSelectedItem()

	// A row is added above the selection: it stays on its row.
	extra := winRow(9999, rnd)
	extra.ID, extra.Fields[1] = "ns-0/aaa-first", "aaa-first"
	ch, del := master.UpdateAt(append(rows, extra), time.Now(), 0)
	v.ShowData(m.Peek(), model.TableChange{Changed: ch, Deleted: del})
	assert.Equal(t, picked, v.GetSelectedItem())
	assert.Equal(t, 51, v.GetSelectedRowIndex())

	// Its row is deleted: the cursor stays where it was.
	rest := model1.Rows{}
	for _, r := range append(rows, extra) {
		if r.ID != picked {
			rest = append(rest, r)
		}
	}
	ch, del = master.UpdateAt(rest, time.Now(), 0)
	v.ShowData(m.Peek(), model.TableChange{Changed: ch, Deleted: del})
	assert.Equal(t, 51, v.GetSelectedRowIndex())
	assert.NotEqual(t, picked, v.GetSelectedItem())

	// Only rows around the screen have cells.
	assert.Less(t, v.view.nbuilt, 120)
}

func TestMarkSpanAcrossRowsWithoutCells(t *testing.T) {
	old := eagerRows
	eagerRows = 0
	t.Cleanup(func() { eagerRows = old })

	rnd := rand.New(rand.NewSource(2)) //nolint:gosec // reproducible.
	master := model1.NewTableData(client.PodGVR)
	master.SetHeader(client.NamespaceAll, winHeader())
	rows := make(model1.Rows, 0, 500)
	for i := range 500 {
		rows = append(rows, winRow(i, rnd))
	}
	master.UpdateAt(rows, time.Now(), 0)
	m := &winModel{data: master}
	v := newWinTable(t, m, 100, 20)
	v.SetSortCol("NAME", true)
	v.ShowData(m.Peek(), model.TableChange{Reset: true})
	v.Select(2, 0)
	v.ToggleMark()
	v.Select(400, 0)
	v.SpanMark()
	assert.Len(t, v.GetSelectedItems(), 399)

	scr := tcell.NewSimulationScreen("UTF-8")
	require.NoError(t, scr.Init())
	scr.SetSize(100, 20)
	v.Draw(scr)
	assert.Equal(t, v.view.gen, v.view.built[400])
}

func TestDrawOnlyBuildsWindow(t *testing.T) {
	old := eagerRows
	eagerRows = 0
	t.Cleanup(func() { eagerRows = old })

	rnd := rand.New(rand.NewSource(3)) //nolint:gosec // reproducible.
	master := model1.NewTableData(client.PodGVR)
	master.SetHeader(client.NamespaceAll, winHeader())
	rows := make(model1.Rows, 0, 30000)
	for i := range 30000 {
		rows = append(rows, winRow(i, rnd))
	}
	master.UpdateAt(rows, time.Now(), 0)
	m := &winModel{data: master}
	v := newWinTable(t, m, 120, 35)
	v.ShowData(m.Peek(), model.TableChange{Reset: true})
	scr := tcell.NewSimulationScreen("UTF-8")
	require.NoError(t, scr.Init())
	scr.SetSize(120, 35)

	v.Draw(scr)
	assert.Less(t, v.view.nbuilt, 150)
	for _, k := range []tcell.Key{tcell.KeyEnd, tcell.KeyHome, tcell.KeyPgDn, tcell.KeyPgDn, tcell.KeyPgUp} {
		v.InputHandler()(tcell.NewEventKey(k, 0, tcell.ModNone), func(tview.Primitive) {})
		v.Draw(scr)
		sel, _ := v.GetSelection()
		id, ok := v.GetRowID(sel)
		require.True(t, ok)
		assert.Equal(t, id, v.GetCell(sel, 0).GetReference())
	}
	assert.Less(t, v.view.nbuilt, 400)
}

func (t *Table) toggleMarkOf(id string) {
	if t.marks.Has(id) {
		t.marks.Delete(id)
	} else {
		t.marks.Insert(id)
	}
	t.Restyle()
}

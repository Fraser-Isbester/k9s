// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func tdFields(td *model1.TableData) [][]string {
	var out [][]string
	td.RowsRange(func(_ int, re model1.RowEvent) bool {
		out = append(out, append([]string(nil), re.Row.Fields...))
		return true
	})

	return out
}

// The decorators work on forks of tables the model keeps and republishes: rows
// are shared between the two, so what decorators write must not leak back.
func TestDecorateCpuMemHeaderRowsCopyOnWrite(t *testing.T) {
	cfg := mock.NewMockConfig(t)
	cfg.SetConnection(mock.NewMockConnection())
	app := NewApp(cfg)

	header := model1.Header{{Name: "NAME"}, {Name: "%CPU/L"}, {Name: "%MEM/L"}}
	re := model1.NewRowEvents(2)
	re.Add(&model1.RowEvent{Row: model1.Row{ID: "a", Fields: model1.Fields{"a", "95", "n/a"}}})
	re.Add(&model1.RowEvent{Row: model1.Row{ID: "b", Fields: model1.Fields{"b", "1", "50"}}})
	src := model1.NewTableDataWithRows(client.PodGVR, header, re)
	want := tdFields(src)

	fork := src.Fork()
	decorateCpuMemHeaderRows(app, fork)

	assert.Equal(t, want, tdFields(src), "decorating modified the table it was forked from")
	assert.NotEqual(t, want, tdFields(fork), "decorating did nothing")

	again := src.Fork()
	decorateCpuMemHeaderRows(app, again)
	assert.Equal(t, tdFields(fork), tdFields(again), "decorating twice gives different results")
}

func TestNamespaceDecorateCopyOnWrite(t *testing.T) {
	cfg := mock.NewMockConfig(t)
	cfg.SetConnection(mock.NewMockConnection())
	app := NewApp(cfg)
	ctx := context.WithValue(context.Background(), internal.KeyApp, app)
	ctx = context.WithValue(ctx, internal.KeyStyles, app.Styles)

	rv := NewNamespace(client.NsGVR)
	require.NoError(t, rv.Init(ctx))
	ns, ok := rv.(*Namespace)
	require.True(t, ok)

	header := model1.Header{{Name: "NAME"}}
	re := model1.NewRowEvents(1)
	re.Add(&model1.RowEvent{Row: model1.Row{ID: "default", Fields: model1.Fields{"default"}}})
	src := model1.NewTableDataWithRows(client.NsGVR, header, re)
	want := tdFields(src)

	for range 3 {
		ns.decorate(src.Fork())
		assert.Equal(t, want, tdFields(src), "decorating modified the table it was forked from")
	}
}

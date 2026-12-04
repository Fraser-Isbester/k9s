// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui_test

import (
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/ui"
	"github.com/stretchr/testify/require"
)

// lookupModel is a model that finds a row without copying its table.
type lookupModel struct{ *benchModel }

func (m lookupModel) FindRow(id string) (model1.RowEvent, bool) {
	m.mx.Lock()
	defer m.mx.Unlock()

	return m.data.FindRow(id)
}

func (m lookupModel) Header() model1.Header {
	m.mx.Lock()
	defer m.mx.Unlock()

	return m.data.Header()
}

// BenchmarkGetSelectedRow is what every cursor move costs when something asks
// for the row under it.
func BenchmarkGetSelectedRow(b *testing.B) {
	bm := newBenchModel(b, 10_000)
	re, ok := bm.data.RowAt(5000)
	require.True(b, ok)
	id := re.Row.ID

	for _, tc := range []struct {
		name string
		m    ui.Tabular
	}{{"10k/peek", bm}, {"10k/find", lookupModel{bm}}} {
		b.Run(tc.name, func(b *testing.B) {
			tv := ui.NewTable(client.PodGVR)
			tv.Init(makeContext())
			tv.SetModel(tc.m)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if tv.GetSelectedRow(id) == nil {
					b.Fatal("row not found")
				}
			}
		})
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

func BenchmarkDecodeRows(b *testing.B) {
	const n = 10_000
	fresh := func() []metav1.TableRow {
		return tableRows(n)
	}

	b.Run("10k/chunked", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			rows := fresh()
			b.StartTimer()
			require.NoError(b, decodeRows(context.Background(), rows, true))
		}
	})

	// One pool task per row, which is what decoding used to do.
	b.Run("10k/pooled", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			b.StopTimer()
			rows := fresh()
			b.StartTimer()
			pool := internal.NewWorkerPool(context.Background(), internal.DefaultPoolSize)
			for i := range rows {
				pool.Add(func(_ context.Context) error {
					row := &rows[i]
					converted, err := runtime.Decode(unstructured.UnstructuredJSONScheme, row.Object.Raw)
					if err != nil {
						return err
					}
					row.Object.Object = converted
					m, _ := meta.Accessor(converted)
					row.Cells = append([]any{m.GetNamespace()}, row.Cells...)

					return nil
				})
			}
			require.Empty(b, pool.Drain())
		}
	})
}

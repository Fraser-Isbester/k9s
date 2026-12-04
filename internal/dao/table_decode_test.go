// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

func tableRows(n int) []metav1.TableRow {
	rr := make([]metav1.TableRow, n)
	for i := range rr {
		raw := fmt.Sprintf(`{"apiVersion":"v1","kind":"Pod","metadata":{"name":"p%d","namespace":"ns%d"}}`, i, i%3)
		rr[i] = metav1.TableRow{Cells: []any{fmt.Sprintf("p%d", i)}, Object: runtime.RawExtension{Raw: []byte(raw)}}
	}

	return rr
}

func TestDecodeRows(t *testing.T) {
	for _, n := range []int{0, 1, 3, 100, 1001} {
		rows := tableRows(n)
		require.NoError(t, decodeRows(context.Background(), rows, true), "n=%d", n)
		for i := range rows {
			u, ok := rows[i].Object.Object.(*unstructured.Unstructured)
			require.True(t, ok)
			assert.Equal(t, fmt.Sprintf("p%d", i), u.GetName())
			assert.Equal(t, []any{fmt.Sprintf("ns%d", i%3), fmt.Sprintf("p%d", i)}, rows[i].Cells)
		}

		// Decoded rows are left alone.
		require.NoError(t, decodeRows(context.Background(), rows, true))
		for i := range rows {
			assert.Len(t, rows[i].Cells, 2)
		}
	}
}

func TestDecodeRowsReportsFailure(t *testing.T) {
	rows := tableRows(50)
	rows[30].Object.Raw = []byte("{")
	require.Error(t, decodeRows(context.Background(), rows, false))
}

func TestDecodeRowsHonorsCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, decodeRows(ctx, tableRows(10), false), context.Canceled)
}

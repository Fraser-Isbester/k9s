// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"strconv"
	"testing"

	mv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"
)

func BenchmarkFetchPodsMetricsMap(b *testing.B) {
	list := &mv1beta1.PodMetricsList{Items: make([]mv1beta1.PodMetrics, 10_000)}
	for i := range list.Items {
		list.Items[i].Namespace, list.Items[i].Name = "ns", "pod-"+strconv.Itoa(i)
	}
	m := NewMetricsServer(allowAll{})
	m.cache.Add(FQN("ns", "pods"), list, mxCacheExpiry)

	b.Run("10k/cached", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := m.FetchPodsMetricsMap(context.Background(), "ns"); err != nil {
				b.Fatal(err)
			}
		}
	})

	// What every call used to cost.
	b.Run("10k/rebuilt", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			hh := make(PodsMetricsMap, len(list.Items))
			for i := range list.Items {
				mx := list.Items[i]
				hh[FQN(mx.Namespace, mx.Name)] = &mx
			}
		}
	})
}

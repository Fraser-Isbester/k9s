// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	mv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"
)

// allowAll is a connection that has metrics and lets everything through.
type allowAll struct{ Connection }

func (allowAll) HasMetrics() bool { return true }

func (allowAll) Config() *Config { return nil }

func (allowAll) CanI(string, *GVR, string, []string) (bool, error) { return true, nil }

func TestMetricsMapsAreSharedWhileListIsCached(t *testing.T) {
	ctx := context.Background()
	m := NewMetricsServer(allowAll{})

	pods := &mv1beta1.PodMetricsList{Items: []mv1beta1.PodMetrics{
		{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "a"}},
		{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "b"}},
	}}
	m.cache.Add(FQN("ns", "pods"), pods, mxCacheExpiry)

	first, err := m.FetchPodsMetricsMap(ctx, "ns")
	require.NoError(t, err)
	require.Len(t, first, 2)
	assert.Equal(t, "a", first["ns/a"].Name)

	second, err := m.FetchPodsMetricsMap(ctx, "ns")
	require.NoError(t, err)
	assert.Same(t, first["ns/a"], second["ns/a"], "the map was built twice for one list")

	// A new list gives a new map.
	m.cache.Add(FQN("ns", "pods"), &mv1beta1.PodMetricsList{Items: pods.Items[:1]}, mxCacheExpiry)
	third, err := m.FetchPodsMetricsMap(ctx, "ns")
	require.NoError(t, err)
	assert.Len(t, third, 1)
	assert.Len(t, first, 2)

	nodes := &mv1beta1.NodeMetricsList{Items: []mv1beta1.NodeMetrics{{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}}}
	m.cache.Add("nodes", nodes, mxCacheExpiry)
	n1, err := m.FetchNodesMetricsMap(ctx)
	require.NoError(t, err)
	n2, err := m.FetchNodesMetricsMap(ctx)
	require.NoError(t, err)
	assert.Same(t, n1["n1"], n2["n1"])
}

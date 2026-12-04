// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"errors"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/cache"
	mv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"
)

// metricsAPI is the metrics-server backend.
type metricsAPI struct {
	conn  Connection
	cache *cache.LRUExpireCache
}

func newMetricsAPI(c Connection, ch *cache.LRUExpireCache) *metricsAPI {
	return &metricsAPI{conn: c, cache: ch}
}

// Kind implements MetricsBackend.
func (*metricsAPI) Kind() MetricsKind { return MetricsServerKind }

// Describe implements MetricsBackend.
func (*metricsAPI) Describe() string { return string(MetricsServerKind) }

// Available implements MetricsBackend. A connection that knows whether it has a
// metrics-server is asked directly: its HasMetrics goes through the facade.
func (m *metricsAPI) Available() bool {
	if m.conn == nil {
		return false
	}
	if c, ok := m.conn.(interface{ hasMetricsServer() bool }); ok {
		return c.hasMetricsServer()
	}

	return m.conn.HasMetrics()
}

// CanReadNodes implements MetricsBackend.
func (m *metricsAPI) CanReadNodes() bool {
	if !m.Available() {
		return false
	}
	ok, err := m.conn.CanI(ClusterScope, NmxGVR, "", ListAccess)

	return err == nil && ok
}

func (m *metricsAPI) checkAccess(ns string, gvr *GVR, msg string) error {
	if !m.Available() {
		return errors.New("no metrics-server detected on cluster")
	}

	auth, err := m.conn.CanI(ns, gvr, "", ListAccess)
	if err != nil {
		return err
	}
	if !auth {
		return errors.New(msg)
	}
	return nil
}

// FetchNodesMetrics implements MetricsBackend.
func (m *metricsAPI) FetchNodesMetrics(ctx context.Context) (*mv1beta1.NodeMetricsList, error) {
	const msg = "user is not authorized to list node metrics"

	mx := new(mv1beta1.NodeMetricsList)
	if err := m.checkAccess(ClusterScope, NmxGVR, msg); err != nil {
		return mx, err
	}

	const key = "nodes"
	if entry, ok := m.cache.Get(key); ok && entry != nil {
		mxList, ok := entry.(*mv1beta1.NodeMetricsList)
		if !ok {
			return nil, fmt.Errorf("expected nodemetricslist but got %T", entry)
		}
		return mxList, nil
	}

	client, err := m.conn.MXDial()
	if err != nil {
		return mx, err
	}
	mxList := &mv1beta1.NodeMetricsList{
		Items: make([]mv1beta1.NodeMetrics, 0, metricsPageSize),
	}
	opts := metav1.ListOptions{Limit: metricsPageSize}
	for {
		page, err := client.MetricsV1beta1().NodeMetricses().List(ctx, opts)
		if err != nil {
			return mx, err
		}
		mxList.Items = append(mxList.Items, page.Items...)
		if page.Continue == "" {
			break
		}
		opts.Continue = page.Continue
	}
	m.cache.Add(key, mxList, mxCacheExpiry)

	return mxList, nil
}

// FetchPodsMetrics implements MetricsBackend.
func (m *metricsAPI) FetchPodsMetrics(ctx context.Context, ns string) (*mv1beta1.PodMetricsList, error) {
	mx := new(mv1beta1.PodMetricsList)
	const msg = "user is not authorized to list pods metrics"

	if ns == NamespaceAll {
		ns = BlankNamespace
	}
	if err := m.checkAccess(ns, PmxGVR, msg); err != nil {
		return mx, err
	}

	key := FQN(ns, "pods")
	if entry, ok := m.cache.Get(key); ok {
		mxList, ok := entry.(*mv1beta1.PodMetricsList)
		if !ok {
			return mx, fmt.Errorf("expected PodMetricsList but got %T", entry)
		}
		return mxList, nil
	}

	client, err := m.conn.MXDial()
	if err != nil {
		return mx, err
	}
	mxList := &mv1beta1.PodMetricsList{
		Items: make([]mv1beta1.PodMetrics, 0, metricsPageSize),
	}
	opts := metav1.ListOptions{Limit: metricsPageSize}
	for {
		page, err := client.MetricsV1beta1().PodMetricses(ns).List(ctx, opts)
		if err != nil {
			return mx, err
		}
		mxList.Items = append(mxList.Items, page.Items...)
		if page.Continue == "" {
			break
		}
		opts.Continue = page.Continue
	}
	m.cache.Add(key, mxList, mxCacheExpiry)

	return mxList, nil
}

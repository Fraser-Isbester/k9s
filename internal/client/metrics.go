// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"fmt"
	"math"
	"math/big"
	"strconv"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/cache"
	mv1beta1 "k8s.io/metrics/pkg/apis/metrics/v1beta1"
)

const (
	mxCacheSize           = 100
	mxCacheExpiry         = 1 * time.Minute
	metricsPageSize int64 = 500
)

// metricsProvider is implemented by connections that own their metrics server.
type metricsProvider interface {
	Metrics() *MetricsServer
}

// DialMetrics returns the metrics server owned by the given connection.
// Connections that don't own one get a fresh server.
func DialMetrics(c Connection) *MetricsServer {
	if p, ok := c.(metricsProvider); ok {
		return p.Metrics()
	}

	return NewMetricsServer(c)
}

// MetricsServer serves cluster metrics for nodes and pods.
type MetricsServer struct {
	Connection

	cache  *cache.LRUExpireCache
	src    MetricsBackend
	spec   *MetricsSpec
	status *statusTracker

	// mapMx guards the metrics maps built from the cached lists.
	mapMx    sync.Mutex
	podMaps  map[string]podsMapEntry
	nodesMap nodesMapEntry

	// gpuMx guards gpuLast.
	gpuMx   sync.Mutex
	gpuLast *gpuMemo
}

// podsMapEntry is the map built from a cached pods metrics list. It is good for
// as long as the list it was built from is the cached one.
type podsMapEntry struct {
	list *mv1beta1.PodMetricsList
	m    PodsMetricsMap
}

type nodesMapEntry struct {
	list *mv1beta1.NodeMetricsList
	m    NodesMetricsMap
}

// NewMetricsServer return a metric server instance.
func NewMetricsServer(c Connection) *MetricsServer {
	m := &MetricsServer{
		Connection: c,
		cache:      cache.NewLRUExpireCache(mxCacheSize),
	}
	m.initSource(c)

	return m
}

// ClusterLoad retrieves all cluster nodes metrics.
func (*MetricsServer) ClusterLoad(nos *v1.NodeList, nmx *mv1beta1.NodeMetricsList, mx *ClusterMetrics) error {
	if nos == nil || nmx == nil {
		return fmt.Errorf("invalid node or node metrics lists")
	}
	nodeMetrics := make(NodesMetrics, len(nos.Items))
	for i := range nos.Items {
		nodeMetrics[nos.Items[i].Name] = NodeMetrics{
			AllocatableCPU: nos.Items[i].Status.Allocatable.Cpu().MilliValue(),
			AllocatableMEM: nos.Items[i].Status.Allocatable.Memory().Value(),
		}
	}
	for i := range nmx.Items {
		if node, ok := nodeMetrics[nmx.Items[i].Name]; ok {
			node.CurrentCPU = nmx.Items[i].Usage.Cpu().MilliValue()
			node.CurrentMEM = nmx.Items[i].Usage.Memory().Value()
			nodeMetrics[nmx.Items[i].Name] = node
		}
	}

	var ccpu, cmem, tcpu, tmem int64
	for _, mx := range nodeMetrics {
		ccpu += mx.CurrentCPU
		cmem += mx.CurrentMEM
		tcpu += mx.AllocatableCPU
		tmem += mx.AllocatableMEM
	}
	mx.PercCPU, mx.PercMEM = ToPercentage(ccpu, tcpu), ToPercentage(cmem, tmem)
	mx.UsedCPU, mx.AllocCPU, mx.UsedMEM, mx.AllocMEM = ccpu, tcpu, cmem, tmem

	return nil
}

// NodesMetrics retrieves metrics for a given set of nodes.
func (*MetricsServer) NodesMetrics(nodes *v1.NodeList, metrics *mv1beta1.NodeMetricsList, mmx NodesMetrics) {
	if nodes == nil || metrics == nil {
		return
	}

	for i := range nodes.Items {
		mmx[nodes.Items[i].Name] = NodeMetrics{
			AllocatableCPU:       nodes.Items[i].Status.Allocatable.Cpu().MilliValue(),
			AllocatableMEM:       ToMB(nodes.Items[i].Status.Allocatable.Memory().Value()),
			AllocatableEphemeral: ToMB(nodes.Items[i].Status.Allocatable.StorageEphemeral().Value()),
			TotalCPU:             nodes.Items[i].Status.Capacity.Cpu().MilliValue(),
			TotalMEM:             ToMB(nodes.Items[i].Status.Capacity.Memory().Value()),
			TotalEphemeral:       ToMB(nodes.Items[i].Status.Capacity.StorageEphemeral().Value()),
		}
	}
	for i := range metrics.Items {
		mx, ok := mmx[metrics.Items[i].Name]
		if !ok {
			continue
		}
		mx.CurrentCPU = metrics.Items[i].Usage.Cpu().MilliValue()
		mx.CurrentMEM = ToMB(metrics.Items[i].Usage.Memory().Value())
		mx.AvailableCPU = mx.AllocatableCPU - mx.CurrentCPU
		mx.AvailableMEM = mx.AllocatableMEM - mx.CurrentMEM
		mmx[metrics.Items[i].Name] = mx
	}
}

// FetchNodesMetricsMap fetch node metrics as a map. The map is shared until
// the metrics are fetched again: callers must not modify it.
func (m *MetricsServer) FetchNodesMetricsMap(ctx context.Context) (NodesMetricsMap, error) {
	mm, err := m.FetchNodesMetrics(ctx)
	if err != nil {
		return nil, err
	}

	m.mapMx.Lock()
	defer m.mapMx.Unlock()
	if m.nodesMap.list == mm {
		return m.nodesMap.m, nil
	}
	hh := make(NodesMetricsMap, len(mm.Items))
	for i := range mm.Items {
		mx := mm.Items[i]
		hh[mx.Name] = &mx
	}
	m.nodesMap = nodesMapEntry{list: mm, m: hh}

	return hh, nil
}

// FetchNodesMetrics return all metrics for nodes.
func (m *MetricsServer) FetchNodesMetrics(ctx context.Context) (*mv1beta1.NodeMetricsList, error) {
	return m.src.FetchNodesMetrics(ctx)
}

// FetchNodeMetrics return all metrics for nodes.
func (m *MetricsServer) FetchNodeMetrics(ctx context.Context, n string) (*mv1beta1.NodeMetrics, error) {
	mmx, err := m.FetchNodesMetricsMap(ctx)
	if err != nil {
		return nil, err
	}

	mx, ok := mmx[n]
	if !ok {
		return nil, fmt.Errorf("unable to retrieve node metrics for %q", n)
	}
	return mx, nil
}

// FetchPodsMetricsMap fetch pods metrics as a map. The map is shared until the
// metrics are fetched again: callers must not modify it.
func (m *MetricsServer) FetchPodsMetricsMap(ctx context.Context, ns string) (PodsMetricsMap, error) {
	mm, err := m.FetchPodsMetrics(ctx, ns)
	if err != nil {
		return nil, err
	}

	m.mapMx.Lock()
	defer m.mapMx.Unlock()
	if e, ok := m.podMaps[ns]; ok && e.list == mm {
		return e.m, nil
	}
	hh := make(PodsMetricsMap, len(mm.Items))
	for i := range mm.Items {
		mx := mm.Items[i]
		hh[FQN(mx.Namespace, mx.Name)] = &mx
	}
	if m.podMaps == nil {
		m.podMaps = make(map[string]podsMapEntry)
	}
	m.podMaps[ns] = podsMapEntry{list: mm, m: hh}

	return hh, nil
}

// FetchPodsMetrics return all metrics for pods in a given namespace.
func (m *MetricsServer) FetchPodsMetrics(ctx context.Context, ns string) (*mv1beta1.PodMetricsList, error) {
	return m.src.FetchPodsMetrics(ctx, ns)
}

// FetchContainersMetrics returns a pod's containers metrics.
func (m *MetricsServer) FetchContainersMetrics(ctx context.Context, fqn string) (ContainersMetrics, error) {
	mm, err := m.FetchPodMetrics(ctx, fqn)
	if err != nil {
		return nil, err
	}

	cmx := make(ContainersMetrics, len(mm.Containers))
	for i := range mm.Containers {
		c := mm.Containers[i]
		cmx[c.Name] = &c
	}

	return cmx, nil
}

// FetchPodMetrics return all metrics for pods in a given namespace.
func (m *MetricsServer) FetchPodMetrics(ctx context.Context, fqn string) (*mv1beta1.PodMetrics, error) {
	ns, _ := Namespaced(fqn)
	if ns == NamespaceAll {
		ns = BlankNamespace
	}

	mmx, err := m.FetchPodsMetricsMap(ctx, ns)
	if err != nil {
		return nil, err
	}
	pmx, ok := mmx[fqn]
	if !ok {
		return nil, fmt.Errorf("unable to locate pod metrics for pod %q", fqn)
	}

	return pmx, nil
}

// PodsMetrics retrieves metrics for all pods in a given namespace.
func (*MetricsServer) PodsMetrics(pods *mv1beta1.PodMetricsList, mmx PodsMetrics) {
	if pods == nil {
		return
	}

	// Compute all pod's containers metrics.
	for i := range pods.Items {
		var mx PodMetrics
		for _, c := range pods.Items[i].Containers {
			mx.CurrentCPU += c.Usage.Cpu().MilliValue()
			mx.CurrentMEM += ToMB(c.Usage.Memory().Value())
		}
		mmx[pods.Items[i].Namespace+"/"+pods.Items[i].Name] = mx
	}
}

// ----------------------------------------------------------------------------
// Helpers...

// MegaByte represents a megabyte.
const MegaByte = 1024 * 1024

// ToMB converts bytes to megabytes.
func ToMB(v int64) int64 {
	return v / MegaByte
}

// ToPercentage computes percentage as string otherwise n/aa.
func ToPercentage(v, dv int64) int {
	if dv == 0 {
		return 0
	}

	// Integer math avoids float rounding errors, e.g. 0.29*100 == 28.999...
	if v <= math.MaxInt64/100 && v >= math.MinInt64/100 {
		return int(v * 100 / dv)
	}
	// Fleet-wide byte totals can make v*100 overflow int64.
	p := new(big.Int).Mul(big.NewInt(v), big.NewInt(100))
	return int(p.Quo(p, big.NewInt(dv)).Int64())
}

// ToPercentageStr computes percentage, but if v2 is 0, it will return NAValue instead of 0.
func ToPercentageStr(v, dv int64) string {
	if dv == 0 {
		return NA
	}

	return strconv.Itoa(ToPercentage(v, dv))
}

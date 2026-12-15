// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/gpu"
	"github.com/derailed/k9s/internal/slogs"
	"k8s.io/apimachinery/pkg/util/cache"
)

const (
	// fleetFetchTimeout bounds how long a refresh waits on the members of a fleet.
	fleetFetchTimeout = 2 * time.Second
	// fleetFetchers is the number of members queried at once.
	fleetFetchers = 4
	// fleetSettle bounds how long the load of the fleet waits for the members
	// that have not told their usage yet: it is not a figure before they do.
	fleetSettle = 5 * time.Second

	k9sGitURL       = "https://api.github.com/repos/derailed/k9s/releases/latest"
	cacheSize       = 10
	cacheExpiry     = 1 * time.Hour
	k9sLatestRevKey = "k9sRev"
)

// ClusterInfoListener registers a listener for model changes.
type ClusterInfoListener interface {
	// ClusterInfoChanged notifies the cluster meta was changed.
	ClusterInfoChanged(prev, curr *ClusterMeta)

	// ClusterInfoUpdated notifies the cluster meta was updated.
	ClusterInfoUpdated(*ClusterMeta)
}

// ClusterMeta represents cluster meta data.
type ClusterMeta struct {
	Context, Cluster    string
	User                string
	K9sVer, K9sLatest   string
	K8sVer              string
	Cpu, Mem, Ephemeral int
	// Metrics tells which source the usage comes from. Its zero value is the
	// default source, which has nothing to tell.
	Metrics MetricsInfo
	// Fleet describes the fleet in fleet mode. It is nil with a single cluster.
	Fleet *FleetMeta
	// GPU tells what the GPUs of the cluster add up to. It is nil if it has
	// none, or in fleet mode, where the fleet tells.
	GPU *GPUMeta
}

// GPUMeta tells what the GPUs of a cluster, or of the clusters of a fleet, add
// up to.
type GPUMeta struct {
	// Alloc is the number of GPUs the pods ask for, Total the number the nodes
	// can allocate.
	Alloc, Total int
	// Util is the mean utilization of the devices it is known of, in percent.
	// It is only worth telling if UtilKnown.
	Util      int
	UtilKnown bool
	// Idle is the number of allocated GPUs that do nothing. It is only worth
	// telling if IdleKnown.
	Idle      int
	IdleKnown bool
	// Reporting is the number of clusters that told what their GPUs are.
	Reporting int
	// Late is how many of them did not answer the last time they were asked.
	Late int
}

// newGPUMeta returns what a sum of GPUs tells, nil if there are none.
func newGPUMeta(s *gpu.Summary, reporting int) *GPUMeta {
	if s == nil || s.Total <= 0 {
		return nil
	}
	m := GPUMeta{Alloc: s.Alloc, Total: s.Total, Idle: s.Idle, IdleKnown: s.IdleKnown, Reporting: reporting}
	if u, ok := s.AvgUtil(); ok {
		m.Util, m.UtilKnown = int(math.Round(u)), true
	}

	return &m
}

func gpuDiffers(a, b *GPUMeta) bool {
	if a == nil || b == nil {
		return a != b
	}

	return *a != *b
}

// FleetMember describes a cluster of the fleet.
type FleetMember struct {
	// Name is the cluster (context) name.
	Name string
	// Alias is the short display name, blank if none.
	Alias string
	// Color is the configured display color, blank if none.
	Color string
	// Version is the server version, blank if unknown.
	Version string
	Health  fleet.Health
	// Metrics tells how the member's usage is served. It is the zero value
	// when the member is not measured.
	Metrics MetricsInfo
}

// Label is the name a member goes by.
func (m *FleetMember) Label() string {
	if m.Alias != "" {
		return m.Alias
	}

	return m.Name
}

// FleetMeta describes the fleet's members and aggregate resource usage.
type FleetMeta struct {
	// Name is the fleet name, blank for an ad-hoc fleet.
	Name    string
	Members []FleetMember
	// Cpu and Mem are the usage of the measured members over their capacity.
	Cpu, Mem int
	// Measured counts the members that reported their usage.
	Measured int
	// Late counts those of them that did not answer the last time they were
	// asked: their figures are from before.
	Late int
	// GPU tells what the GPUs of the members add up to. It is nil if they have
	// none.
	GPU *GPUMeta
}

// Ready returns the number of members that are ready.
func (f *FleetMeta) Ready() int {
	var n int
	for i := range f.Members {
		if f.Members[i].Health == fleet.Ready {
			n++
		}
	}

	return n
}

// Status returns a concise human-readable fleet status string that degrades
// gracefully to "syncing 0/N…" or "offline" when 0 clusters are live.
func (f *FleetMeta) Status() string {
	total := len(f.Members)
	if total == 0 {
		return offlineWord
	}
	ready := f.Ready()
	if ready > 0 {
		return fmt.Sprintf("%d/%d live", ready, total)
	}
	for i := range f.Members {
		if f.Members[i].Health == fleet.Connecting || f.Members[i].Health == fleet.Syncing {
			return fmt.Sprintf("syncing 0/%d…", total)
		}
	}

	return offlineWord
}

// Label is the name of the fleet.
func (f *FleetMeta) Label() string {
	if f.Name == "" {
		return "ad-hoc"
	}

	return f.Name
}

func fleetDiffers(a, b *FleetMeta) bool {
	if a == nil || b == nil {
		return a != b
	}

	return a.Name != b.Name || a.Late != b.Late || !slices.Equal(a.Members, b.Members) || gpuDiffers(a.GPU, b.GPU)
}

// FleetRef is a cluster of the fleet, as the header fetches its details.
type FleetRef struct {
	Name, Alias, Color string
	Health             fleet.Health
	// Version fetches the server version. It is nil if the cluster has no
	// connection.
	Version func(context.Context) (string, error)
	// Load fetches the cluster's usage. It is nil if the cluster has no
	// connection.
	Load func(context.Context) (client.ClusterMetrics, error)
	// Metrics tells how the cluster's metrics source fares. It is nil if the
	// cluster has no connection.
	Metrics func() client.MetricsStatus
	// GPU fetches what the cluster's GPUs add up to. It is nil if the cluster
	// has no connection.
	GPU func(context.Context) (gpu.Summary, error)
}

// FleetView lists the clusters of the fleet.
type FleetView struct {
	Name    string
	Members []FleetRef
}

// FleetSource returns the fleet, or nil with a single cluster.
type FleetSource func() *FleetView

// NewClusterMeta returns a new instance.
func NewClusterMeta() *ClusterMeta {
	return &ClusterMeta{
		Context:   client.NA,
		Cluster:   client.NA,
		User:      client.NA,
		K9sVer:    client.NA,
		K8sVer:    client.NA,
		Cpu:       0,
		Mem:       0,
		Ephemeral: 0,
	}
}

// Deltas diffs cluster meta return true if different, false otherwise.
func (c *ClusterMeta) Deltas(n *ClusterMeta) bool {
	if c.Cpu != n.Cpu || c.Mem != n.Mem || c.Ephemeral != n.Ephemeral || c.Metrics != n.Metrics || gpuDiffers(c.GPU, n.GPU) {
		return true
	}

	if fleetDiffers(c.Fleet, n.Fleet) {
		return true
	}

	return c.Context != n.Context ||
		c.Cluster != n.Cluster ||
		c.User != n.User ||
		c.K8sVer != n.K8sVer ||
		c.K9sVer != n.K9sVer ||
		c.K9sLatest != n.K9sLatest
}

// ClusterInfo models cluster metadata.
type ClusterInfo struct {
	cluster   *Cluster
	factory   dao.Factory
	data      *ClusterMeta
	version   string
	cfg       *config.K9s
	listeners []ClusterInfoListener
	cache     *cache.LRUExpireCache
	mx        sync.RWMutex

	fleetFn  FleetSource
	versions map[string]string
	loads    map[string]client.ClusterMetrics
	gpus     map[string]gpu.Summary
	// answered holds the members that told their usage, or why not, since they
	// are ready. settleFrom is when the load of the fleet started to wait on
	// the others.
	answered   map[string]struct{}
	settleFrom time.Time
	// fetchTimeout bounds the wait for the members of a fleet.
	fetchTimeout time.Duration
	// refreshFn replaces the refresh in tests.
	refreshFn func()
	// stragglers counts the fetches in flight; tests join them.
	stragglers sync.WaitGroup
	// round numbers the fetches of the members. A fetch outlives its round when
	// a member is slow: the round each figure was last stored in keeps such a
	// straggler from overwriting what a later round told of the same member.
	round                         uint64
	loadRound, gpuRound, verRound rounds
	refreshing                    bool
	nextRefresh                   *refreshWait
}

// rounds tells, per member, the newest round that stored or cleared a figure.
type rounds map[string]uint64

// take tells if round may write for name: only a round that is not older than
// the last to write does. It becomes the latest if final, which a failure to
// answer in time is not: a slower answer of an earlier round is still the best
// there is.
func (r rounds) take(name string, round uint64, final bool) bool {
	if round < r[name] {
		return false
	}
	if final {
		r[name] = round
	}

	return true
}

// late counts the figures that the current round did not tell: they are what
// an earlier one did, kept for want of an answer.
func late[V any](r rounds, held map[string]V, round uint64) int {
	n := 0
	for name := range held {
		if r[name] < round {
			n++
		}
	}

	return n
}

// refreshWait is a refresh that callers queued behind a running one wait for.
type refreshWait struct {
	done    chan struct{}
	callers int
}

// NewClusterInfo returns a new instance.
func NewClusterInfo(f dao.Factory, v string, cfg *config.K9s) *ClusterInfo {
	c := ClusterInfo{
		factory: f,
		cluster: NewCluster(f),
		data:    NewClusterMeta(),
		version: v,
		cfg:     cfg,
		cache:   cache.NewLRUExpireCache(cacheSize),
	}

	return &c
}

func (c *ClusterInfo) fetchK9sLatestRev() string {
	rev, ok := c.cache.Get(k9sLatestRevKey)
	if ok {
		return rev.(string)
	}

	latestRev, err := fetchLatestRev()
	if err != nil {
		slog.Warn("k9s latest rev fetch failed", slogs.Error, err)
	} else {
		c.cache.Add(k9sLatestRevKey, latestRev, cacheExpiry)
	}

	return latestRev
}

// Reset resets context and reload.
func (c *ClusterInfo) Reset(f dao.Factory) {
	if f == nil {
		return
	}
	c.Rebind(f)
	c.Refresh()
}

// SetFleetSource has the model describe the fleet in fleet mode.
func (c *ClusterInfo) SetFleetSource(fn FleetSource) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.fleetFn = fn
}

// SetFleetFetchTimeout bounds how long a refresh waits on the members of a
// fleet. Zero restores the default.
func (c *ClusterInfo) SetFleetFetchTimeout(d time.Duration) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.fetchTimeout = d
}

// fleetMeta describes the fleet. Versions are fetched concurrently, a few at
// a time, and waited for at most fetchTimeout: a slow member keeps the version
// last seen, and its answer is kept for the next refresh.
func (c *ClusterInfo) fleetMeta(v *FleetView) *FleetMeta {
	c.mx.Lock()
	if c.versions == nil {
		c.versions = make(map[string]string)
	}
	if c.loads == nil {
		c.loads = make(map[string]client.ClusterMetrics)
	}
	if c.gpus == nil {
		c.gpus = make(map[string]gpu.Summary)
	}
	if c.answered == nil {
		c.answered = make(map[string]struct{})
	}
	if c.loadRound == nil {
		c.loadRound, c.gpuRound, c.verRound = make(rounds), make(rounds), make(rounds)
	}
	c.round++
	round := c.round
	c.forgetLeft(v, round)
	for _, m := range v.Members {
		// Every member asked has rounds to close when it leaves, even one
		// that never answered.
		for _, r := range []rounds{c.loadRound, c.gpuRound, c.verRound} {
			r[m.Name] += 0
		}
		if m.Load == nil || m.Health != fleet.Ready {
			// What can't be measured now doesn't count in the fleet's load.
			c.loadRound.take(m.Name, round, true)
			delete(c.loads, m.Name)
			delete(c.answered, m.Name)
		}
		if m.GPU == nil || m.Health != fleet.Ready {
			c.gpuRound.take(m.Name, round, true)
			delete(c.gpus, m.Name)
		}
	}
	timeout := cmp.Or(c.fetchTimeout, fleetFetchTimeout)
	c.mx.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	sem := make(chan struct{}, fleetFetchers)
	done := make(chan struct{}, len(v.Members))
	var pending int
	for _, m := range v.Members {
		if m.Version == nil || (m.Health != fleet.Ready && m.Health != fleet.Degraded) {
			continue
		}
		pending++
		c.stragglers.Add(1)
		go func() {
			defer c.stragglers.Done()
			defer func() { done <- struct{}{} }()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			c.fetchMember(ctx, &m, round)
		}()
	}
wait:
	for ; pending > 0; pending-- {
		select {
		case <-done:
		case <-ctx.Done():
			break wait
		}
	}

	c.mx.Lock()
	defer c.mx.Unlock()
	// A fetch from before a cluster left may have stored its figures meanwhile.
	c.forgetLeft(v, round)
	meta := &FleetMeta{Name: v.Name, Members: make([]FleetMember, 0, len(v.Members))}
	for _, m := range v.Members {
		meta.Members = append(meta.Members, FleetMember{
			Name:    m.Name,
			Alias:   m.Alias,
			Color:   m.Color,
			Version: c.versions[m.Name],
			Health:  m.Health,
			Metrics: c.memberMetrics(&m),
		})
	}

	c.setLoad(v, meta, round)

	sum := c.gpuTotal()
	meta.GPU = newGPUMeta(&sum, len(c.gpus))
	if meta.GPU != nil {
		meta.GPU.Late = late(c.gpuRound, c.gpus, round)
	}

	return meta
}

// forgetLeft drops what was told of the clusters that are not members of v, or
// of every cluster if v is nil: a cluster that left does not count in the
// fleet, and one that comes back starts afresh. Their rounds are not dropped
// but closed at round, which is newer than any fetch still out for them: an
// answer from before a cluster left is not taken once it is back. The lock is
// held.
func (c *ClusterInfo) forgetLeft(v *FleetView, round uint64) {
	in := make(map[string]struct{})
	if v != nil {
		for _, m := range v.Members {
			in[m.Name] = struct{}{}
		}
	}
	for _, r := range []rounds{c.loadRound, c.gpuRound, c.verRound} {
		for name := range r {
			if _, ok := in[name]; !ok {
				r[name] = round
			}
		}
	}
	forgetOthers(c.loads, in)
	forgetOthers(c.gpus, in)
	forgetOthers(c.versions, in)
	forgetOthers(c.answered, in)
}

// forgetOthers deletes the entries of held whose name is not in keep.
func forgetOthers[V any](held map[string]V, keep map[string]struct{}) {
	for name := range held {
		if _, ok := keep[name]; !ok {
			delete(held, name)
		}
	}
}

// setLoad tells the load of the fleet in its meta. The lock is held.
func (c *ClusterInfo) setLoad(v *FleetView, meta *FleetMeta, round uint64) {
	// The load of a fleet is its total usage over its total capacity, not the
	// mean of its clusters' percentages: big clusters weigh more.
	var mx client.ClusterMetrics
	for _, l := range c.loads {
		mx.Add(&l)
	}
	meta.Measured, meta.Late = len(c.loads), late(c.loadRound, c.loads, round)
	meta.Cpu, meta.Mem = client.ToPercentage(mx.UsedCPU, mx.AllocCPU), client.ToPercentage(mx.UsedMEM, mx.AllocMEM)
	if c.settling(v) {
		// A figure over the members that answered first is not the fleet's.
		meta.Measured, meta.Late, meta.Cpu, meta.Mem = 0, 0, 0, 0
		if p := c.prevFleet(); p != nil {
			meta.Measured, meta.Late, meta.Cpu, meta.Mem = p.Measured, p.Late, p.Cpu, p.Mem
		}
	}
}

// prevFleet returns what the last refresh told of the fleet, nil if nothing.
// The lock is held.
func (c *ClusterInfo) prevFleet() *FleetMeta {
	if c.data == nil {
		return nil
	}

	return c.data.Fleet
}

// settling tells if a member that is ready and has a usage to tell has not
// told it yet, or one is still connecting and may have one, for no longer than
// fleetSettle. The lock is held.
func (c *ClusterInfo) settling(v *FleetView) bool {
	for _, m := range v.Members {
		_, answered := c.answered[m.Name]
		switch {
		case m.Health == fleet.Connecting:
		case m.Load == nil || m.Health != fleet.Ready || answered:
			continue
		}
		if c.settleFrom.IsZero() {
			c.settleFrom = time.Now()
		}

		return time.Since(c.settleFrom) < fleetSettle
	}
	c.settleFrom = time.Time{}

	return false
}

// fetchMember asks a member for its load, GPUs and version, and keeps what it
// answers unless a later round has told better.
func (c *ClusterInfo) fetchMember(ctx context.Context, m *FleetRef, round uint64) {
	if m.Load != nil && m.Health == fleet.Ready {
		mx, err := m.Load(ctx)
		// Judged once: the deadline may pass between two looks at it.
		told := err == nil || ctx.Err() == nil
		c.mx.Lock()
		// An answer that comes after a later round has told better is dropped;
		// one that comes late and finds nothing newer stands.
		if c.loadRound.take(m.Name, round, told) {
			if told {
				// Not having answered in time is not an answer; a usage that
				// came late is.
				c.answered[m.Name] = struct{}{}
			}
			switch {
			case err == nil:
				c.loads[m.Name] = mx
			case told:
				// The member says it has no usage to tell.
				delete(c.loads, m.Name)
			default:
				// It did not answer in time, which tells nothing: the figure
				// of an earlier round stays, and is shown as late.
			}
		}
		c.mx.Unlock()
	}
	c.fetchGPU(ctx, m, round)
	ver, err := m.Version(ctx)
	if err != nil || ver == "" {
		return
	}
	c.mx.Lock()
	if c.verRound.take(m.Name, round, true) {
		c.versions[m.Name] = ver
	}
	c.mx.Unlock()
}

// fetchGPU keeps what the GPUs of a member add up to, or forgets it if they
// can't be told. A round older than the one that last stored them is dropped.
func (c *ClusterInfo) fetchGPU(ctx context.Context, m *FleetRef, round uint64) {
	if m.GPU == nil || m.Health != fleet.Ready {
		return
	}
	sum, err := m.GPU(ctx)
	told := err == nil || ctx.Err() == nil
	c.mx.Lock()
	defer c.mx.Unlock()
	if !c.gpuRound.take(m.Name, round, told) {
		return
	}
	switch {
	case err == nil:
		c.gpus[m.Name] = sum
	case told:
		delete(c.gpus, m.Name)
	default:
		// Not answering in time tells nothing: what an earlier round told
		// stays, and is shown as late.
	}
}

// gpuTotal adds up the GPUs of the members. The lock is held.
func (c *ClusterInfo) gpuTotal() gpu.Summary {
	var sum gpu.Summary
	for _, g := range c.gpus {
		sum.Alloc, sum.Total = sum.Alloc+g.Alloc, sum.Total+g.Total
		sum.Measured, sum.UtilSum = sum.Measured+g.Measured, sum.UtilSum+g.UtilSum
		sum.Idle, sum.IdleKnown = sum.Idle+g.Idle, sum.IdleKnown || g.IdleKnown
	}

	return sum
}

// clusterGPU tells what the GPUs of the cluster add up to, nil if it has none
// or they can't be told.
func clusterGPU(fn func(context.Context) (gpu.Summary, error), f dao.Factory) *GPUMeta {
	timeout := fleetFetchTimeout
	if f != nil && f.Client() != nil && f.Client().Config() != nil {
		timeout = f.Client().Config().CallTimeout()
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	sum, err := fn(ctx)
	if err != nil {
		return nil
	}

	return newGPUMeta(&sum, 1)
}

// Rebind points the model to a new factory without refreshing.
// Use it when the connection backing the factory changed.
func (c *ClusterInfo) Rebind(f dao.Factory) {
	if f == nil {
		return
	}

	c.mx.Lock()
	defer c.mx.Unlock()
	c.factory, c.cluster, c.data = f, NewCluster(f), NewClusterMeta()
}

// Refresh fetches the latest cluster meta. Callers that come while one is
// running share the next, which starts once it is over: one refresh at a time,
// and whoever asks gets one that began after the call.
func (c *ClusterInfo) Refresh() {
	c.mx.Lock()
	if c.refreshing {
		if c.nextRefresh == nil {
			c.nextRefresh = &refreshWait{done: make(chan struct{})}
		}
		w := c.nextRefresh
		w.callers++
		c.mx.Unlock()
		<-w.done

		return
	}
	c.refreshing = true
	c.mx.Unlock()

	c.runRefresh()
	for {
		c.mx.Lock()
		w := c.nextRefresh
		c.nextRefresh = nil
		if w == nil {
			c.refreshing = false
			c.mx.Unlock()

			return
		}
		c.mx.Unlock()
		c.runRefresh()
		close(w.done)
	}
}

func (c *ClusterInfo) runRefresh() {
	if c.refreshFn != nil {
		c.refreshFn()
		return
	}
	c.refresh()
}

func (c *ClusterInfo) refresh() {
	c.mx.RLock()
	factory, cluster := c.factory, c.cluster
	c.mx.RUnlock()

	data := NewClusterMeta()
	if factory != nil && factory.Client() != nil && cluster != nil && factory.Client().ConnectionOK() {
		data.Context = cluster.ContextName()
		data.Cluster = cluster.ClusterName()
		data.User = cluster.UserName()
		data.K8sVer = cluster.Version()
		ctx, cancel := context.WithTimeout(context.Background(), factory.Client().Config().CallTimeout())
		defer cancel()
		var mx client.ClusterMetrics
		err := cluster.Metrics(ctx, &mx)
		if err == nil {
			data.Cpu, data.Mem, data.Ephemeral = mx.PercCPU, mx.PercMEM, mx.PercEphemeral
		}
		data.Metrics = newMetricsInfo(client.DialMetrics(factory.Client()).Status(), err != nil)
	}
	c.mx.RLock()
	fleetFn := c.fleetFn
	c.mx.RUnlock()
	if fleetFn != nil {
		v := fleetFn()
		if v != nil && len(v.Members) == 1 && v.Members[0].GPU != nil {
			data.GPU = clusterGPU(v.Members[0].GPU, factory)
		}
		if v != nil && len(v.Members) > 1 {
			data.Fleet = c.fleetMeta(v)
			if data.Fleet.Measured > 0 {
				data.Cpu, data.Mem = data.Fleet.Cpu, data.Fleet.Mem
			} else {
				data.Cpu, data.Mem = 0, 0
			}
		} else {
			// Out of fleet mode nothing of the members is shown or kept.
			c.mx.Lock()
			c.round++
			c.forgetLeft(nil, c.round)
			c.mx.Unlock()
		}
	}
	data.K9sVer = c.version
	v1 := NewSemVer(data.K9sVer)

	var latestRev string
	if c.cfg != nil && !c.cfg.SkipLatestRevCheck {
		latestRev = c.fetchK9sLatestRev()
	}
	v2 := NewSemVer(latestRev)

	data.K9sVer, data.K9sLatest = v1.String(), v2.String()
	if v1.IsCurrent(v2) {
		data.K9sLatest = ""
	}

	c.mx.RLock()
	prev := c.data
	c.mx.RUnlock()
	if prev.Deltas(data) {
		c.fireMetaChanged(prev, data)
	} else {
		c.fireNoMetaChanged(data)
	}
	c.mx.Lock()
	c.data = data
	c.mx.Unlock()
}

// AddListener adds a new model listener.
func (c *ClusterInfo) AddListener(l ClusterInfoListener) {
	c.listeners = append(c.listeners, l)
}

// RemoveListener delete a listener from the list.
func (c *ClusterInfo) RemoveListener(l ClusterInfoListener) {
	victim := -1
	for i, lis := range c.listeners {
		if lis == l {
			victim = i
			break
		}
	}

	if victim >= 0 {
		c.listeners = append(c.listeners[:victim], c.listeners[victim+1:]...)
	}
}

func (c *ClusterInfo) fireMetaChanged(prev, cur *ClusterMeta) {
	for _, l := range c.listeners {
		l.ClusterInfoChanged(prev, cur)
	}
}

func (c *ClusterInfo) fireNoMetaChanged(data *ClusterMeta) {
	for _, l := range c.listeners {
		l.ClusterInfoUpdated(data)
	}
}

// Helpers...

func fetchLatestRev() (string, error) {
	slog.Debug("Fetching latest k9s rev...")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, k9sGitURL, http.NoBody)
	if err != nil {
		return "", err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return "", err
	}
	defer func() {
		if resp.Body != nil {
			_ = resp.Body.Close()
		}
	}()

	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	m := make(map[string]any, 20)
	if err := json.Unmarshal(b, &m); err != nil {
		return "", err
	}

	if v, ok := m["name"]; ok {
		slog.Debug("K9s latest rev", slogs.Revision, v.(string))
		return v.(string), nil
	}

	return "", errors.New("no version found")
}

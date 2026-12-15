// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package gpu lists the GPUs of the clusters of a fleet: the devices an
// exporter reports, joined with what the Kubernetes API says of the nodes that
// hold them and the pods that use them.
package gpu

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/render"
)

const (
	// KeyEnv is the context key of the Env the GPU model reads.
	KeyEnv internal.ContextKey = "gpuEnv"
	// KeyOpts is the context key of the Opts of the GPU model.
	KeyOpts internal.ContextKey = "gpuOpts"

	// DefaultTimeout bounds what is asked of one cluster by default.
	DefaultTimeout = 4 * time.Second
)

// Limits are the thresholds that flag a device.
type Limits = render.GPULimits

// DefaultLimits returns the thresholds used when nothing tells otherwise.
func DefaultLimits() Limits {
	return render.DefaultGPULimits()
}

// Member is a cluster of the fleet, as the GPU model sees it.
type Member struct {
	// Name identifies the cluster: it is the name of its session.
	Name string
	// Display is what to call the cluster: its alias, else its context.
	Display string
	// Health tells how the connection to the cluster is doing.
	Health string
	// Ready is true if the cluster can be asked for data.
	Ready bool
	// Factory reads the cluster. It is nil if the cluster is not connected.
	Factory dao.Factory
}

// Env is what the GPU model needs of the app.
type Env struct {
	// Members lists the clusters, the current context first.
	Members func() []Member
	// Timeout bounds what is asked of each cluster. DefaultTimeout if zero.
	Timeout time.Duration
	// Now tells the time. time.Now if nil.
	Now func() time.Time
}

func (e *Env) timeout() time.Duration {
	if e.Timeout > 0 {
		return e.Timeout
	}

	return DefaultTimeout
}

func (e *Env) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}

	return time.Now()
}

// WithEnv adds the env to a model context.
func WithEnv(ctx context.Context, e *Env) context.Context {
	return context.WithValue(ctx, KeyEnv, e)
}

// EnvFrom returns the env of a model context.
func EnvFrom(ctx context.Context) (*Env, bool) {
	e, ok := ctx.Value(KeyEnv).(*Env)

	return e, ok && e != nil && e.Members != nil
}

// Opts tunes the GPU model.
type Opts struct {
	// ByNode lists a row per node rather than per device.
	ByNode bool
	// ByDomain lists a row per topology domain rather than per device or node.
	ByDomain bool
	// IdleOnly keeps the devices that are allocated and idle, or the nodes/domains that have some.
	IdleOnly bool
	// Stats, if set, is told what the last listing found.
	Stats *Stats
}

// WithOpts adds options to a model context.
func WithOpts(ctx context.Context, o *Opts) context.Context {
	return context.WithValue(ctx, KeyOpts, o)
}

func optsFrom(ctx context.Context) *Opts {
	if o, ok := ctx.Value(KeyOpts).(*Opts); ok && o != nil {
		return o
	}

	return new(Opts)
}

// Failure is a cluster whose GPUs could not be read in full.
type Failure struct {
	Name string
	Err  error
}

// Stats is what the last listing found, for the view's title.
type Stats struct {
	mx       sync.Mutex
	sum      Summary
	noSource []string
	failed   []Failure
	limits   Limits
}

// Set records a listing.
func (s *Stats) Set(sum *Summary, noSource []string, failed []Failure, l Limits) {
	s.mx.Lock()
	defer s.mx.Unlock()

	if sum != nil {
		s.sum = *sum
	} else {
		s.sum = Summary{}
	}
	s.noSource, s.failed, s.limits = noSource, failed, l
}

// Snapshot returns the last listing: the summary, the names of the clusters
// that have no GPU metrics source, and those that could not be read in full.
func (s *Stats) Snapshot() (sum Summary, noSource []string, failed []Failure) {
	s.mx.Lock()
	defer s.mx.Unlock()

	return s.sum, slices.Clone(s.noSource), slices.Clone(s.failed)
}

// Limits returns the thresholds the last listing was colored with.
func (s *Stats) Limits() Limits {
	s.mx.Lock()
	defer s.mx.Unlock()

	if s.limits == (Limits{}) {
		return DefaultLimits()
	}

	return s.limits
}

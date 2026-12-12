// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package watch implements a deterministic, zero-token-while-waiting background
// watcher manager for Kubernetes events/conditions and PromQL thresholds.
package watch

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Kind identifies what a watcher monitors.
type Kind string

const (
	// KindK8sEvent watches Kubernetes events matching a reason (e.g. OOMKilled).
	KindK8sEvent Kind = "k8s_event"
	// KindK8sCondition watches a Kubernetes resource condition (e.g. Ready) or pod restarts.
	KindK8sCondition Kind = "k8s_condition"
	// KindPromQL evaluates a PromQL instant query against a numeric threshold.
	KindPromQL Kind = "promql"
)

// Action determines what happens when a watch fires.
type Action string

const (
	// ActionNotify flashes or displays a notification in the TUI.
	ActionNotify Action = "notify"
	// ActionTriage triggers a single-turn agent triage when the watch fires.
	ActionTriage Action = "triage"
)

// Op is a comparison operator for numeric thresholds.
type Op string

const (
	OpGT  Op = ">"
	OpLT  Op = "<"
	OpGTE Op = ">="
	OpLTE Op = "<="
	OpEQ  Op = "=="
)

// Defaults.
const (
	DefaultInterval   = 5 * time.Second
	DefaultMaxWatches = 32
	eventBufferSize   = 64
)

// Spec defines a background watch condition.
type Spec struct {
	Label   string
	Kind    Kind
	Cluster string

	// K8s fields (KindK8sEvent and KindK8sCondition).
	Namespace string
	Resource  string
	Name      string
	Reason    string // KindK8sEvent: e.g. "OOMKilled", "BackOff"
	Condition string // KindK8sCondition: e.g. "Ready", "Available"
	Restarts  *int   // KindK8sCondition: fire when restart count >= *Restarts

	// PromQL fields (KindPromQL).
	Expr  string
	Op    Op
	Value float64
	For   time.Duration

	// Common controls.
	Interval time.Duration
	Timeout  time.Duration
	OnFire   Action
}

// WatchInfo is a read-only snapshot of an active watch.
type WatchInfo struct {
	ID        string        `json:"id"`
	Label     string        `json:"label"`
	Kind      Kind          `json:"kind"`
	Cluster   string        `json:"cluster,omitempty"`
	Namespace string        `json:"namespace,omitempty"`
	Resource  string        `json:"resource,omitempty"`
	Name      string        `json:"name,omitempty"`
	Condition string        `json:"condition,omitempty"`
	Reason    string        `json:"reason,omitempty"`
	Expr      string        `json:"expr,omitempty"`
	Op        Op            `json:"op,omitempty"`
	Value     float64       `json:"value,omitempty"`
	For       time.Duration `json:"for,omitempty"`
	Timeout   time.Duration `json:"timeout,omitempty"`
	OnFire    Action        `json:"on_fire"`
	CreatedAt time.Time     `json:"created_at"`
	ExpiresAt time.Time     `json:"expires_at,omitempty"`
}

// FireEvent is emitted when a watch triggers or times out.
type FireEvent struct {
	ID       string    `json:"id"`
	Label    string    `json:"label"`
	Reason   string    `json:"reason"`
	TimedOut bool      `json:"timed_out"`
	Action   Action    `json:"action"`
	Details  string    `json:"details,omitempty"`
	At       time.Time `json:"at"`
}

// K8sEvent represents a Kubernetes event observed by an informer or watcher.
type K8sEvent struct {
	Cluster   string
	Namespace string
	Resource  string
	Name      string
	Reason    string
	Message   string
	At        time.Time
}

// K8sEventSource streams K8s events matching a spec until ctx is canceled.
type K8sEventSource interface {
	Subscribe(ctx context.Context, spec *Spec) (<-chan K8sEvent, error)
}

// K8sConditionChecker checks whether a K8s resource condition or restart threshold is met.
type K8sConditionChecker interface {
	CheckCondition(ctx context.Context, spec *Spec) (matched bool, details string, err error)
}

// PromEvaluator evaluates a PromQL instant query and returns a numeric sample value.
type PromEvaluator interface {
	EvalScalar(ctx context.Context, cluster, expr string) (val float64, ok bool, err error)
}

// Options configures a Manager.
type Options struct {
	K8sEvents       K8sEventSource
	K8sConditions   K8sConditionChecker
	Prom            PromEvaluator
	OnFire          func(FireEvent)
	DefaultInterval time.Duration
	MaxWatches      int
	Now             func() time.Time
}

type entry struct {
	info   WatchInfo
	spec   Spec
	cancel context.CancelFunc
}

// Manager runs background watches without consuming model tokens while waiting.
type Manager struct {
	opts   Options
	events chan FireEvent
	seq    atomic.Uint64

	mx      sync.Mutex
	watches map[string]*entry
	closed  bool

	wg sync.WaitGroup
}

// NewManager creates a new background watcher manager.
func NewManager(opts *Options) *Manager {
	var o Options
	if opts != nil {
		o = *opts
	}
	if o.DefaultInterval <= 0 {
		o.DefaultInterval = DefaultInterval
	}
	if o.MaxWatches <= 0 {
		o.MaxWatches = DefaultMaxWatches
	}
	if o.Now == nil {
		o.Now = time.Now
	}

	return &Manager{
		opts:    o,
		events:  make(chan FireEvent, eventBufferSize),
		watches: make(map[string]*entry),
	}
}

// Events returns a channel that receives FireEvents as watches trigger or time out.
func (m *Manager) Events() <-chan FireEvent {
	return m.events
}

// Add validates spec, starts a background watcher, and returns its ID.
func (m *Manager) Add(spec *Spec) (string, error) {
	if spec == nil {
		return "", errors.New("watch spec is required")
	}
	s := *spec
	if err := m.normalizeAndValidate(&s); err != nil {
		return "", err
	}

	m.mx.Lock()
	if m.closed {
		m.mx.Unlock()
		return "", errors.New("watch manager is closed")
	}
	if len(m.watches) >= m.opts.MaxWatches {
		m.mx.Unlock()
		return "", fmt.Errorf("maximum active watches (%d) reached", m.opts.MaxWatches)
	}

	id := fmt.Sprintf("w-%d", m.seq.Add(1))
	now := m.opts.Now()
	var expiresAt time.Time
	if s.Timeout > 0 {
		expiresAt = now.Add(s.Timeout)
	}

	ctx, cancel := context.WithCancel(context.Background())
	e := &entry{
		info: WatchInfo{
			ID:        id,
			Label:     s.Label,
			Kind:      s.Kind,
			Cluster:   s.Cluster,
			Namespace: s.Namespace,
			Resource:  s.Resource,
			Name:      s.Name,
			Condition: s.Condition,
			Reason:    s.Reason,
			Expr:      s.Expr,
			Op:        s.Op,
			Value:     s.Value,
			For:       s.For,
			Timeout:   s.Timeout,
			OnFire:    s.OnFire,
			CreatedAt: now,
			ExpiresAt: expiresAt,
		},
		spec:   s,
		cancel: cancel,
	}
	m.watches[id] = e
	m.wg.Add(1)
	m.mx.Unlock()

	go m.runWatch(ctx, e)
	return id, nil
}

// List returns snapshots of all currently active watches, sorted by CreatedAt then ID.
func (m *Manager) List() []WatchInfo {
	m.mx.Lock()
	out := make([]WatchInfo, 0, len(m.watches))
	for _, e := range m.watches {
		out = append(out, e.info)
	}
	m.mx.Unlock()

	slices.SortFunc(out, func(a, b WatchInfo) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	return out
}

// Count returns the number of currently active watches.
func (m *Manager) Count() int {
	m.mx.Lock()
	defer m.mx.Unlock()
	return len(m.watches)
}

// Cancel stops an active watch by ID. Returns true if the watch existed.
func (m *Manager) Cancel(id string) bool {
	m.mx.Lock()
	e, ok := m.watches[id]
	if ok {
		delete(m.watches, id)
	}
	m.mx.Unlock()

	if !ok {
		return false
	}
	e.cancel()
	return true
}

// Close cancels all active watches and waits for all watcher goroutines to exit.
func (m *Manager) Close() {
	m.mx.Lock()
	if m.closed {
		m.mx.Unlock()
		return
	}
	m.closed = true
	cancels := make([]context.CancelFunc, 0, len(m.watches))
	for id, e := range m.watches {
		cancels = append(cancels, e.cancel)
		delete(m.watches, id)
	}
	m.mx.Unlock()

	for _, cancel := range cancels {
		cancel()
	}
	m.wg.Wait()
}

func (m *Manager) normalizeAndValidate(s *Spec) error {
	if s.OnFire == "" {
		s.OnFire = ActionNotify
	}
	if s.OnFire != ActionNotify && s.OnFire != ActionTriage {
		return fmt.Errorf("invalid on_fire action %q: must be %q or %q", s.OnFire, ActionNotify, ActionTriage)
	}
	if s.Interval <= 0 {
		s.Interval = m.opts.DefaultInterval
	}
	if s.Timeout < 0 {
		return errors.New("timeout must be non-negative")
	}
	if s.For < 0 {
		return errors.New("for duration must be non-negative")
	}

	switch s.Kind {
	case KindK8sEvent:
		if m.opts.K8sEvents == nil {
			return errors.New("k8s_event watch backend is not configured")
		}
		if strings.TrimSpace(s.Reason) == "" {
			return errors.New("k8s_event watch requires a non-empty reason")
		}
		if s.Label == "" {
			s.Label = defaultK8sLabel("event:"+s.Reason, s.Cluster, s.Namespace, s.Resource, s.Name)
		}
	case KindK8sCondition:
		if m.opts.K8sConditions == nil {
			return errors.New("k8s_condition watch backend is not configured")
		}
		if strings.TrimSpace(s.Condition) == "" && s.Restarts == nil {
			return errors.New("k8s_condition watch requires condition or restarts")
		}
		if s.Restarts != nil && *s.Restarts < 0 {
			return errors.New("restarts threshold must be non-negative")
		}
		if s.Label == "" {
			target := s.Condition
			if target == "" && s.Restarts != nil {
				target = fmt.Sprintf("restarts>=%d", *s.Restarts)
			}
			s.Label = defaultK8sLabel(target, s.Cluster, s.Namespace, s.Resource, s.Name)
		}
	case KindPromQL:
		if m.opts.Prom == nil {
			return errors.New("promql watch backend is not configured")
		}
		if strings.TrimSpace(s.Expr) == "" {
			return errors.New("promql watch requires a non-empty expr")
		}
		if !validOp(s.Op) {
			return fmt.Errorf("invalid comparison operator %q", s.Op)
		}
		if s.Label == "" {
			s.Label = fmt.Sprintf("%s %s %g", s.Expr, s.Op, s.Value)
		}
	default:
		return fmt.Errorf("unsupported watch kind %q", s.Kind)
	}

	return nil
}

func defaultK8sLabel(cond, cluster, ns, res, name string) string {
	var parts []string
	if cluster != "" {
		parts = append(parts, cluster)
	}
	target := res
	if ns != "" {
		if target != "" {
			target += " " + ns
		} else {
			target = ns
		}
	}
	if name != "" {
		if ns != "" {
			target += "/" + name
		} else if target != "" {
			target += " " + name
		} else {
			target = name
		}
	}
	if target != "" {
		parts = append(parts, target)
	}
	parts = append(parts, cond)
	return strings.Join(parts, " ")
}

func validOp(op Op) bool {
	switch op {
	case OpGT, OpLT, OpGTE, OpLTE, OpEQ:
		return true
	default:
		return false
	}
}

func compareOp(actual float64, op Op, threshold float64) bool {
	switch op {
	case OpGT:
		return actual > threshold
	case OpLT:
		return actual < threshold
	case OpGTE:
		return actual >= threshold
	case OpLTE:
		return actual <= threshold
	case OpEQ:
		return actual == threshold
	default:
		return false
	}
}

func (m *Manager) runWatch(ctx context.Context, e *entry) {
	defer m.wg.Done()
	defer e.cancel()

	if e.spec.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, time.Now().Add(e.spec.Timeout))
		defer cancel()
	}

	switch e.spec.Kind {
	case KindK8sEvent:
		m.runK8sEvent(ctx, e)
	case KindK8sCondition:
		m.runK8sCondition(ctx, e)
	case KindPromQL:
		m.runPromQL(ctx, e)
	}
}

func (m *Manager) runK8sEvent(ctx context.Context, e *entry) {
	var evCh <-chan K8sEvent
	if m.opts.K8sEvents != nil {
		ch, err := m.opts.K8sEvents.Subscribe(ctx, &e.spec)
		if err == nil {
			evCh = ch
		}
	}

	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				m.fire(e, &FireEvent{
					ID:       e.info.ID,
					Label:    e.info.Label,
					Reason:   fmt.Sprintf("timeout after %s waiting for event %s", e.spec.Timeout, e.spec.Reason),
					TimedOut: true,
					Action:   e.spec.OnFire,
					At:       m.opts.Now(),
				})
			}
			return
		case ev, ok := <-evCh:
			if !ok {
				// Source closed; wait for cancellation or timeout without busy-looping.
				evCh = nil
				continue
			}
			if !matchesK8sEvent(&e.spec, &ev) {
				continue
			}
			m.fire(e, &FireEvent{
				ID:      e.info.ID,
				Label:   e.info.Label,
				Reason:  fmt.Sprintf("k8s event %s", ev.Reason),
				Action:  e.spec.OnFire,
				Details: ev.Message,
				At:      m.opts.Now(),
			})
			return
		}
	}
}

func matchesK8sEvent(s *Spec, ev *K8sEvent) bool {
	if s.Cluster != "" && ev.Cluster != "" && ev.Cluster != s.Cluster {
		return false
	}
	if s.Namespace != "" && ev.Namespace != "" && ev.Namespace != s.Namespace {
		return false
	}
	if s.Resource != "" && ev.Resource != "" && !strings.EqualFold(ev.Resource, s.Resource) {
		return false
	}
	if s.Name != "" && ev.Name != "" && ev.Name != s.Name {
		return false
	}
	return strings.EqualFold(ev.Reason, s.Reason)
}

func (m *Manager) runK8sCondition(ctx context.Context, e *entry) {
	ticker := time.NewTicker(e.spec.Interval)
	defer ticker.Stop()

	fireTimeout := func() {
		m.fire(e, &FireEvent{
			ID:       e.info.ID,
			Label:    e.info.Label,
			Reason:   fmt.Sprintf("timeout after %s waiting for %s", e.spec.Timeout, e.info.Label),
			TimedOut: true,
			Action:   e.spec.OnFire,
			At:       m.opts.Now(),
		})
	}

	check := func() bool {
		if m.opts.K8sConditions == nil {
			return false
		}
		matched, details, err := m.opts.K8sConditions.CheckCondition(ctx, &e.spec)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				fireTimeout()
				return true
			}
			return false
		}
		if !matched {
			return false
		}
		reason := fmt.Sprintf("condition %s matched", e.spec.Condition)
		if e.spec.Condition == "" && e.spec.Restarts != nil {
			reason = fmt.Sprintf("restarts >= %d matched", *e.spec.Restarts)
		}
		m.fire(e, &FireEvent{
			ID:      e.info.ID,
			Label:   e.info.Label,
			Reason:  reason,
			Action:  e.spec.OnFire,
			Details: details,
			At:      m.opts.Now(),
		})
		return true
	}

	if check() {
		return
	}

	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				fireTimeout()
			}
			return
		case <-ticker.C:
			if check() {
				return
			}
		}
	}
}

func (m *Manager) runPromQL(ctx context.Context, e *entry) {
	ticker := time.NewTicker(e.spec.Interval)
	defer ticker.Stop()

	fireTimeout := func() {
		m.fire(e, &FireEvent{
			ID:       e.info.ID,
			Label:    e.info.Label,
			Reason:   fmt.Sprintf("timeout after %s waiting for promql %s %s %g", e.spec.Timeout, e.spec.Expr, e.spec.Op, e.spec.Value),
			TimedOut: true,
			Action:   e.spec.OnFire,
			At:       m.opts.Now(),
		})
	}

	var matchedSince time.Time

	check := func() bool {
		if m.opts.Prom == nil {
			return false
		}
		val, ok, err := m.opts.Prom.EvalScalar(ctx, e.spec.Cluster, e.spec.Expr)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
				fireTimeout()
				return true
			}
			matchedSince = time.Time{}
			return false
		}
		if !ok || !compareOp(val, e.spec.Op, e.spec.Value) {
			matchedSince = time.Time{}
			return false
		}
		now := m.opts.Now()
		if e.spec.For > 0 {
			if matchedSince.IsZero() {
				matchedSince = now
				return false
			}
			if now.Sub(matchedSince) < e.spec.For {
				return false
			}
		}
		m.fire(e, &FireEvent{
			ID:      e.info.ID,
			Label:   e.info.Label,
			Reason:  fmt.Sprintf("promql %s %s %g (actual=%g)", e.spec.Expr, e.spec.Op, e.spec.Value, val),
			Action:  e.spec.OnFire,
			Details: fmt.Sprintf("value=%g threshold=%s%g", val, e.spec.Op, e.spec.Value),
			At:      now,
		})
		return true
	}

	if check() {
		return
	}

	for {
		select {
		case <-ctx.Done():
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				fireTimeout()
			}
			return
		case <-ticker.C:
			if check() {
				return
			}
		}
	}
}

func (m *Manager) fire(e *entry, ev *FireEvent) {
	m.mx.Lock()
	_, active := m.watches[e.info.ID]
	if active {
		delete(m.watches, e.info.ID)
	}
	m.mx.Unlock()

	if !active {
		return
	}

	select {
	case m.events <- *ev:
	default:
	}

	if m.opts.OnFire != nil {
		m.opts.OnFire(*ev)
	}
}

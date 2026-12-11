// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package fleet manages the set of clusters a k9s session is connected to.
//
// It must not import the model or view packages: they build on it.
package fleet

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/watch"
)

const (
	defaultConcurrency = 4
	defaultDialTimeout = 10 * time.Second
)

// Dialer builds a connection to the context a config is pinned to.
type Dialer func(ctx context.Context, cfg *client.Config) (client.Connection, error)

// ProxyFunc is a per request proxy selector, as taken by client.Config.SetProxy.
type ProxyFunc = func(*http.Request) (*url.URL, error)

// Options configures a fleet.
type Options struct {
	// Dialer builds connections. Defaults to client.NewConnection.
	Dialer Dialer
	// Concurrency is the max number of clusters dialed in parallel. Dialing may
	// run credential plugins, which are expensive. Defaults to 4.
	Concurrency int
	// DialTimeout bounds how long a single cluster may take to dial.
	// Defaults to 10s.
	DialTimeout time.Duration
	// FailAfter is the number of consecutive failed health checks after which a
	// session is Offline rather than Stale.
	FailAfter int
	// ProxyFor optionally returns the proxy to use for a context. A nil proxy
	// clears the one inherited from the base config.
	ProxyFor func(context string) (ProxyFunc, error)
	// MetricsFor optionally returns how a context's metrics are served. nil
	// is metrics-server.
	MetricsFor func(context string) *client.MetricsSpec
	// OnReady is called each time Dial or Redial connects a session, once the
	// session is usable. It runs on the dialing goroutine and must not call
	// back into Dial or Redial.
	OnReady func(*Session)
}

// Fleet is a dynamic set of ephemeral cluster sessions. It is safe for concurrent use.
type Fleet struct {
	base    *client.Config
	opts    Options
	sem     chan struct{}
	life    context.Context
	endLife context.CancelFunc
	bgWG    sync.WaitGroup

	mx       sync.RWMutex
	order    []ClusterName
	sessions map[ClusterName]*Session
	servers  map[string]ClusterName
	skipped  map[string]string
	closed   bool

	subMx     sync.RWMutex
	nextSubID uint64
	subs      map[uint64]EventListener
}

// New returns an empty fleet whose sessions are derived from the base config.
func New(base *client.Config, opts Options) *Fleet {
	if opts.Dialer == nil {
		opts.Dialer = defaultDialer
	}
	if opts.Concurrency < 1 {
		opts.Concurrency = defaultConcurrency
	}
	if opts.DialTimeout <= 0 {
		opts.DialTimeout = defaultDialTimeout
	}
	life, endLife := context.WithCancel(context.Background())

	return &Fleet{
		base:     base,
		opts:     opts,
		sem:      make(chan struct{}, opts.Concurrency),
		life:     life,
		endLife:  endLife,
		sessions: make(map[ClusterName]*Session),
		servers:  make(map[string]ClusterName),
		skipped:  make(map[string]string),
		subs:     make(map[uint64]EventListener),
	}
}

func defaultDialer(_ context.Context, cfg *client.Config) (client.Connection, error) {
	conn, err := client.NewConnection(cfg, slog.Default())
	if err != nil {
		return nil, err
	}

	return conn, nil
}

// Subscribe registers a listener for fleet lifecycle and cluster state events.
// The returned function unregisters the listener and is safe to call multiple times.
func (f *Fleet) Subscribe(fn EventListener) func() {
	if fn == nil {
		return func() {}
	}
	f.subMx.Lock()
	f.nextSubID++
	id := f.nextSubID
	f.subs[id] = fn
	f.subMx.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			f.subMx.Lock()
			delete(f.subs, id)
			f.subMx.Unlock()
		})
	}
}

func (f *Fleet) emit(ev *Event) {
	if ev.At.IsZero() {
		ev.At = time.Now()
	}
	f.subMx.RLock()
	if len(f.subs) == 0 {
		f.subMx.RUnlock()
		return
	}
	listeners := make([]EventListener, 0, len(f.subs))
	for _, fn := range f.subs {
		listeners = append(listeners, fn)
	}
	f.subMx.RUnlock()

	for _, fn := range listeners {
		fn(*ev)
	}
}

func (f *Fleet) onSessionStateChange(s *Session, prev, next Health, err error) {
	f.emit(&Event{
		Kind:    EventStateChanged,
		Cluster: s.name,
		Session: s,
		Prev:    prev,
		State:   next,
		Err:     err,
	})
}

// Dial connects to the given contexts synchronously using a bounded worker pool.
// Every context must exist in the kubeconfig, or nothing is dialed and an error
// is returned: that is a typo, not an outage. Contexts already in the fleet are
// left alone, and contexts pointing at an API server another session already
// uses are skipped (see Skipped).
//
// Unreachable clusters don't make Dial fail: they are registered as Offline
// sessions, carrying the error, so they can be shown and redialed. Dial only
// returns an error for unknown contexts or if ctx is done.
func (f *Fleet) Dial(ctx context.Context, contexts ...string) error {
	servers, err := f.resolveServers(contexts)
	if err != nil {
		return err
	}
	pending, err := f.register(contexts, servers)
	if err != nil {
		return err
	}
	f.emitAdded(pending)
	f.dialBatch(ctx, pending)

	return ctx.Err()
}

// DialAsync validates and registers the given contexts immediately in Connecting
// state, emits EventAdded for each, and dials them asynchronously in a bounded
// worker pool without blocking the caller.
func (f *Fleet) DialAsync(ctx context.Context, contexts ...string) error {
	servers, err := f.resolveServers(contexts)
	if err != nil {
		return err
	}
	pending, err := f.register(contexts, servers)
	if err != nil {
		return err
	}
	f.emitAdded(pending)
	if len(pending) == 0 {
		return nil
	}

	bctx, cancel := f.bindFleet(ctx)
	if err := f.goBackground(func() {
		defer cancel()
		f.dialBatch(bctx, pending)
	}); err != nil {
		cancel()
		return err
	}

	return nil
}

// goBackground runs fn on a goroutine tracked by Close. The closed check and
// the WaitGroup registration share f.mx with Close, so work is either refused
// or guaranteed to be waited for.
func (f *Fleet) goBackground(fn func()) error {
	f.mx.Lock()
	if f.closed {
		f.mx.Unlock()
		return errors.New("fleet is closed")
	}
	f.bgWG.Add(1)
	f.mx.Unlock()

	go func() {
		defer f.bgWG.Done()
		fn()
	}()

	return nil
}

// Reconcile dynamically reconciles the fleet's active clusters against desired
// contexts: missing contexts are dialed asynchronously via DialAsync, and
// contexts no longer in desired are evicted without disturbing unchanged sessions.
func (f *Fleet) Reconcile(ctx context.Context, desired []string) error {
	// Validate before evicting: a typo must not destroy a working fleet.
	if _, err := f.resolveServers(desired); err != nil {
		return err
	}
	want := make(map[ClusterName]struct{}, len(desired))
	for _, n := range desired {
		want[ClusterName(n)] = struct{}{}
	}

	var toEvict []ClusterName
	f.mx.RLock()
	if f.closed {
		f.mx.RUnlock()
		return errors.New("fleet is closed")
	}
	for _, n := range f.order {
		if _, ok := want[n]; !ok {
			toEvict = append(toEvict, n)
		}
	}
	f.mx.RUnlock()

	for _, n := range toEvict {
		f.Evict(n)
	}
	if len(desired) == 0 {
		return nil
	}

	return f.DialAsync(ctx, desired...)
}

func (f *Fleet) emitAdded(pending []*Session) {
	for _, s := range pending {
		f.emit(&Event{
			Kind:    EventAdded,
			Cluster: s.name,
			Session: s,
			Prev:    Connecting,
			State:   s.Health(),
		})
	}
}

func (f *Fleet) bindFleet(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	c, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(f.life, cancel)

	return c, func() {
		stop()
		cancel()
	}
}

// dialBatch dials pending sessions using a bounded worker pool of at most
// f.opts.Concurrency goroutines, respecting ctx cancellation.
func (f *Fleet) dialBatch(ctx context.Context, pending []*Session) {
	if len(pending) == 0 {
		return
	}
	workers := min(f.opts.Concurrency, len(pending))
	jobs := make(chan *Session)

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for s := range jobs {
				if ctx.Err() != nil {
					s.fail(ctx.Err())
					continue
				}
				if err := f.dialInto(ctx, s); err != nil {
					slog.Warn("Unable to dial cluster", slogs.Context, s.context, slogs.Error, err)
				}
			}
		}()
	}

	for _, s := range pending {
		if ctx.Err() != nil {
			s.fail(ctx.Err())
			continue
		}
		select {
		case jobs <- s:
		case <-ctx.Done():
			s.fail(ctx.Err())
		}
	}
	close(jobs)
	wg.Wait()
}

// resolveServers validates the contexts and resolves the API server of each.
func (f *Fleet) resolveServers(contexts []string) (map[string]string, error) {
	raw, err := f.base.RawConfig()
	if err != nil {
		return nil, fmt.Errorf("unable to load kubeconfig: %w", err)
	}
	var unknown []string
	out := make(map[string]string, len(contexts))
	for _, n := range contexts {
		ct, ok := raw.Contexts[n]
		if !ok {
			unknown = append(unknown, fmt.Sprintf("%q", n))
			continue
		}
		if cl, ok := raw.Clusters[ct.Cluster]; ok {
			out[n] = normalizeServer(cl.Server)
		}
	}
	if len(unknown) > 0 {
		return nil, fmt.Errorf("unknown context(s) %s", strings.Join(unknown, ", "))
	}

	return out, nil
}

// register adds a placeholder session for each new context, in the requested
// order, and returns the ones to dial.
func (f *Fleet) register(contexts []string, servers map[string]string) ([]*Session, error) {
	f.mx.Lock()
	defer f.mx.Unlock()

	if f.closed {
		return nil, errors.New("fleet is closed")
	}
	var pending []*Session
	for _, n := range contexts {
		name := ClusterName(n)
		if _, ok := f.sessions[name]; ok {
			continue
		}
		if srv := servers[n]; srv != "" {
			if other, ok := f.servers[srv]; ok {
				f.skipped[n] = fmt.Sprintf("same API server as context %q", other)
				continue
			}
			f.servers[srv] = name
		}
		s := newSession(name, n, servers[n], f.opts.FailAfter, f.onSessionStateChange)
		f.sessions[name] = s
		f.order = append(f.order, name)
		pending = append(pending, s)
	}

	return pending, nil
}

// dialInto dials the session's context, waiting for a free slot first, and
// records the outcome on the session.
func (f *Fleet) dialInto(ctx context.Context, s *Session) error {
	ctx, cancel := s.bind(ctx)
	defer cancel()
	conn, err := f.dial(ctx, s.context)
	if err != nil {
		s.fail(err)
		return err
	}
	if !s.connect(conn, watch.NewFactory(conn)) {
		return errors.New("session closed while dialing")
	}
	f.ready(s)

	return nil
}

func (f *Fleet) dial(ctx context.Context, name string) (client.Connection, error) {
	// A select picks at random among ready cases: a context that ended must
	// not lose to a free slot, or to a dialer that ignores it.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case f.sem <- struct{}{}:
		defer func() { <-f.sem }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	cfg, err := f.base.ForContext(name)
	if err != nil {
		return nil, err
	}
	if f.opts.ProxyFor != nil {
		cfg.SetProxy(nil)
		proxy, err := f.opts.ProxyFor(name)
		if err != nil {
			return nil, err
		}
		if proxy != nil {
			cfg.SetProxy(proxy)
		}
	}

	if f.opts.MetricsFor != nil {
		cfg.SetMetricsSpec(f.opts.MetricsFor(name))
	}

	dctx, cancel := context.WithTimeout(ctx, f.opts.DialTimeout)
	defer cancel()

	type result struct {
		conn client.Connection
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		conn, err := f.opts.Dialer(dctx, cfg)
		ch <- result{conn, err}
	}()

	select {
	case r := <-ch:
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if r.err == nil && r.conn == nil {
			return nil, fmt.Errorf("dialing context %q returned no connection", name)
		}
		return r.conn, r.err
	case <-dctx.Done():
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("dialing context %q timed out after %s", name, f.opts.DialTimeout)
	}
}

// Adopt wraps an already built connection and factory, such as the
// application's own one, without dialing again. A nil factory is built from
// the connection. The session is named after the connection's context.
func (f *Fleet) Adopt(conn client.Connection, factory *watch.Factory) (*Session, error) {
	if conn == nil {
		return nil, errors.New("no connection to adopt")
	}
	ctxName := conn.ActiveContext()
	if ctxName == "" {
		return nil, errors.New("connection has no active context")
	}
	var server string
	if cfg := conn.Config(); cfg != nil {
		if raw, err := cfg.RawConfig(); err == nil {
			if ct, ok := raw.Contexts[ctxName]; ok && raw.Clusters[ct.Cluster] != nil {
				server = normalizeServer(raw.Clusters[ct.Cluster].Server)
			}
		}
	}
	name := ClusterName(ctxName)

	f.mx.Lock()
	if f.closed {
		f.mx.Unlock()
		return nil, errors.New("fleet is closed")
	}
	if _, ok := f.sessions[name]; ok {
		f.mx.Unlock()
		return nil, fmt.Errorf("cluster %q is already in the fleet", name)
	}
	if other, ok := f.servers[server]; ok && server != "" {
		f.skipped[ctxName] = fmt.Sprintf("same API server as context %q", other)
		f.mx.Unlock()
		return nil, fmt.Errorf("context %q uses the same API server as %q", ctxName, other)
	}
	if factory == nil {
		factory = watch.NewFactory(conn)
	}
	s := newSession(name, ctxName, server, f.opts.FailAfter, f.onSessionStateChange)
	if conn.ConnectionOK() {
		s.conn, s.factory = conn, factory
		s.health.Observe(true)
	} else {
		s.conn, s.factory, s.lastErr = conn, factory, errUnreachable
		s.health.Fail()
	}
	f.sessions[name] = s
	f.order = append(f.order, name)
	if server != "" {
		f.servers[server] = name
	}
	f.mx.Unlock()

	f.emit(&Event{
		Kind:    EventAdded,
		Cluster: name,
		Session: s,
		Prev:    Connecting,
		State:   s.Health(),
		Err:     s.Err(),
	})

	return s, nil
}

// Redial builds a new connection for a session, e.g. to recover an Offline one,
// and swaps it in on success. The session's previous factory is terminated.
// If dialing fails the error is returned; a session that was connected keeps
// its working connection, one that was not stays Offline.
func (f *Fleet) Redial(ctx context.Context, name ClusterName) error {
	s, ok := f.Get(name)
	if !ok {
		return fmt.Errorf("unknown cluster %q", name)
	}
	ctx, cancel := s.bind(ctx)
	defer cancel()
	conn, err := f.dial(ctx, s.context)
	if err != nil {
		if s.Conn() == nil {
			s.fail(err)
		}
		return err
	}
	if !s.connect(conn, watch.NewFactory(conn)) {
		return fmt.Errorf("cluster %q was removed while redialing", name)
	}
	f.ready(s)

	return nil
}

// RedialAsync triggers a non-blocking Redial for a session in the background.
func (f *Fleet) RedialAsync(ctx context.Context, name ClusterName) error {
	if _, ok := f.Get(name); !ok {
		return fmt.Errorf("unknown cluster %q", name)
	}
	bctx, cancel := f.bindFleet(ctx)
	if err := f.goBackground(func() {
		defer cancel()
		if err := f.Redial(bctx, name); err != nil {
			slog.Warn("Unable to redial cluster", slogs.Context, string(name), slogs.Error, err)
		}
	}); err != nil {
		cancel()
		return err
	}

	return nil
}

func (f *Fleet) ready(s *Session) {
	if f.opts.OnReady != nil {
		f.opts.OnReady(s)
	}
}

// Evict drops a session from the fleet, closes it, and emits EventRemoved.
// Equivalent to Remove.
func (f *Fleet) Evict(name ClusterName) {
	f.Remove(name)
}

// Remove drops a session from the fleet, closes it, and emits EventRemoved.
func (f *Fleet) Remove(name ClusterName) {
	f.mx.Lock()
	s, ok := f.sessions[name]
	var prev Health
	if ok {
		prev = s.Health()
		delete(f.sessions, name)
		delete(f.servers, s.server)
		for i, n := range f.order {
			if n == name {
				f.order = append(f.order[:i:i], f.order[i+1:]...)
				break
			}
		}
	}
	f.mx.Unlock()

	if ok {
		s.Close()
		f.emit(&Event{
			Kind:    EventRemoved,
			Cluster: name,
			Session: s,
			Prev:    prev,
			State:   Offline,
		})
	}
}

// Sessions returns a copy of the sessions, in insertion order.
func (f *Fleet) Sessions() []*Session {
	f.mx.RLock()
	defer f.mx.RUnlock()

	ss := make([]*Session, 0, len(f.order))
	for _, n := range f.order {
		ss = append(ss, f.sessions[n])
	}

	return ss
}

// Ready returns the sessions that are Live, in insertion order.
func (f *Fleet) Ready() []*Session {
	var ss []*Session
	for _, s := range f.Sessions() {
		if s.Health() == Live {
			ss = append(ss, s)
		}
	}

	return ss
}

// Summary returns a point-in-time breakdown of cluster states across the fleet.
func (f *Fleet) Summary() HealthSummary {
	f.mx.RLock()
	defer f.mx.RUnlock()

	var sum HealthSummary
	sum.Total = len(f.order)
	for _, n := range f.order {
		switch f.sessions[n].Health() {
		case Connecting:
			sum.Connecting++
		case Syncing:
			sum.Syncing++
		case Live:
			sum.Live++
		case Stale:
			sum.Stale++
		case Offline:
			sum.Offline++
		}
	}

	return sum
}

// Get returns a session by name.
func (f *Fleet) Get(name ClusterName) (*Session, bool) {
	f.mx.RLock()
	defer f.mx.RUnlock()

	s, ok := f.sessions[name]

	return s, ok
}

// Skipped returns the contexts that were not added, with the reason why.
func (f *Fleet) Skipped() map[string]string {
	f.mx.RLock()
	defer f.mx.RUnlock()

	out := make(map[string]string, len(f.skipped))
	for k, v := range f.skipped {
		out[k] = v
	}

	return out
}

// AnyLive returns any currently Live session (in insertion order), or nil if
// no session in the fleet is Live.
func (f *Fleet) AnyLive() *Session {
	f.mx.RLock()
	defer f.mx.RUnlock()

	for _, n := range f.order {
		if s := f.sessions[n]; s != nil && s.Health() == Live {
			return s
		}
	}

	return nil
}

// DefaultSession returns a currently Live session if one exists, otherwise the
// first session in the fleet, or nil if the fleet is empty.
func (f *Fleet) DefaultSession() *Session {
	if s := f.AnyLive(); s != nil {
		return s
	}
	f.mx.RLock()
	defer f.mx.RUnlock()

	if len(f.order) == 0 {
		return nil
	}

	return f.sessions[f.order[0]]
}

// Meta lazily unions API resource metadata across all currently Live sessions.
// When no sessions are Live, it returns the static (non-discovered) entries.
func (f *Fleet) Meta() *dao.Meta {
	u := dao.NewMeta()
	static := dao.MetaFor(nil)
	for _, gvr := range static.AllGVRs() {
		if res, err := static.MetaFor(gvr); err == nil {
			u.RegisterMeta(gvr.String(), res)
		}
	}
	for _, s := range f.Ready() {
		sm := s.Meta()
		for _, gvr := range sm.AllGVRs() {
			if _, err := u.MetaFor(gvr); err == nil {
				continue
			}
			if res, err := sm.MetaFor(gvr); err == nil {
				u.RegisterMeta(gvr.String(), res)
			}
		}
	}

	return u
}

// Close closes every session, cancels any in-flight async dials, and waits for
// background dial workers to exit. The fleet can't be used afterwards.
func (f *Fleet) Close() {
	f.mx.Lock()
	ss := make([]*Session, 0, len(f.order))
	for _, n := range f.order {
		ss = append(ss, f.sessions[n])
	}
	f.order, f.sessions, f.servers, f.closed = nil, make(map[ClusterName]*Session), make(map[string]ClusterName), true
	f.mx.Unlock()

	f.endLife()
	for _, s := range ss {
		s.Close()
	}
	f.bgWG.Wait()
}

// normalizeServer reduces an API server address to scheme, host and port so
// equivalent spellings compare equal.
func normalizeServer(server string) string {
	u, err := url.Parse(server)
	if err != nil || u.Host == "" {
		return strings.ToLower(strings.TrimRight(server, "/"))
	}
	port := u.Port()
	if port == "" {
		port = "443"
		if u.Scheme == "http" {
			port = "80"
		}
	}

	return strings.ToLower(u.Scheme+"://"+u.Hostname()+":"+port) + strings.TrimRight(u.Path, "/")
}

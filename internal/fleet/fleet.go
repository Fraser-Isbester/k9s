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
	// session is Failed rather than Degraded.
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

// Fleet is a set of cluster sessions. It is safe for concurrent use.
type Fleet struct {
	base *client.Config
	opts Options
	sem  chan struct{}

	mx       sync.RWMutex
	order    []ClusterName
	sessions map[ClusterName]*Session
	servers  map[string]ClusterName
	skipped  map[string]string
	primary  ClusterName
	closed   bool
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

	return &Fleet{
		base:     base,
		opts:     opts,
		sem:      make(chan struct{}, opts.Concurrency),
		sessions: make(map[ClusterName]*Session),
		servers:  make(map[string]ClusterName),
		skipped:  make(map[string]string),
	}
}

func defaultDialer(_ context.Context, cfg *client.Config) (client.Connection, error) {
	conn, err := client.NewConnection(cfg, slog.Default())
	if err != nil {
		return nil, err
	}

	return conn, nil
}

// Dial connects to the given contexts. Every context must exist in the
// kubeconfig, or nothing is dialed and an error is returned: that is a typo,
// not an outage. Contexts already in the fleet are left alone, and contexts
// pointing at an API server another session already uses are skipped (see
// Skipped).
//
// Unreachable clusters don't make Dial fail: they are registered as Failed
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

	var wg sync.WaitGroup
	for _, s := range pending {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f.dialInto(ctx, s); err != nil {
				slog.Warn("Unable to dial cluster", slogs.Context, s.context, slogs.Error, err)
			}
		}()
	}
	wg.Wait()

	return ctx.Err()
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
		s := newSession(name, n, servers[n], f.opts.FailAfter)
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
	// The dialer may ignore its context: stop waiting for it, whatever it does.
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
// application's primary one, without dialing again. A nil factory is built from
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
	defer f.mx.Unlock()
	if f.closed {
		return nil, errors.New("fleet is closed")
	}
	if _, ok := f.sessions[name]; ok {
		return nil, fmt.Errorf("cluster %q is already in the fleet", name)
	}
	if other, ok := f.servers[server]; ok && server != "" {
		f.skipped[ctxName] = fmt.Sprintf("same API server as context %q", other)
		return nil, fmt.Errorf("context %q uses the same API server as %q", ctxName, other)
	}
	if factory == nil {
		factory = watch.NewFactory(conn)
	}
	s := newSession(name, ctxName, server, f.opts.FailAfter)
	if conn.ConnectionOK() {
		s.connect(conn, factory)
	} else {
		s.conn, s.factory = conn, factory
		s.fail(errUnreachable)
	}
	f.sessions[name] = s
	f.order = append(f.order, name)
	if server != "" {
		f.servers[server] = name
	}

	return s, nil
}

// Redial builds a new connection for a session, e.g. to recover a Failed one,
// and swaps it in on success. The session's previous factory is terminated.
// If dialing fails the error is returned; a session that was connected keeps
// its working connection, one that was not stays Failed.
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

func (f *Fleet) ready(s *Session) {
	if f.opts.OnReady != nil {
		f.opts.OnReady(s)
	}
}

// Remove drops a session from the fleet and closes it.
func (f *Fleet) Remove(name ClusterName) {
	f.mx.Lock()
	s, ok := f.sessions[name]
	if ok {
		delete(f.sessions, name)
		delete(f.servers, s.server)
		for i, n := range f.order {
			if n == name {
				f.order = append(f.order[:i:i], f.order[i+1:]...)
				break
			}
		}
		if f.primary == name {
			f.primary = ""
		}
	}
	f.mx.Unlock()

	if ok {
		s.Close()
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

// Ready returns the sessions that are healthy, in insertion order.
func (f *Fleet) Ready() []*Session {
	var ss []*Session
	for _, s := range f.Sessions() {
		if s.Health() == Ready {
			ss = append(ss, s)
		}
	}

	return ss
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

// Primary returns the primary session: the one chosen with SetPrimary or else
// the first one. It is nil for an empty fleet.
func (f *Fleet) Primary() *Session {
	f.mx.RLock()
	defer f.mx.RUnlock()

	if s, ok := f.sessions[f.primary]; ok {
		return s
	}
	if len(f.order) == 0 {
		return nil
	}

	return f.sessions[f.order[0]]
}

// SetPrimary chooses the primary session.
func (f *Fleet) SetPrimary(name ClusterName) error {
	f.mx.Lock()
	defer f.mx.Unlock()

	if _, ok := f.sessions[name]; !ok {
		return fmt.Errorf("unknown cluster %q", name)
	}
	f.primary = name

	return nil
}

// Close closes every session. The fleet can't be used afterwards.
func (f *Fleet) Close() {
	f.mx.Lock()
	ss := make([]*Session, 0, len(f.order))
	for _, n := range f.order {
		ss = append(ss, f.sessions[n])
	}
	f.order, f.sessions, f.servers, f.primary, f.closed = nil, make(map[ClusterName]*Session), make(map[string]ClusterName), "", true
	f.mx.Unlock()

	for _, s := range ss {
		s.Close()
	}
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

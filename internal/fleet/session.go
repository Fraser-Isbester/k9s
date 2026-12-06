// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleet

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/derailed/k9s/internal/watch"
)

// ClusterName identifies a cluster within a fleet. It is opaque and unique.
// For now it equals the kube context name.
type ClusterName string

// Session bundles everything k9s knows about one cluster: its connection, the
// informer factory feeding on it, the resource metadata discovered on it and
// its health.
//
// The connection and factory are nil until the cluster has been dialed
// successfully. The factory is created but never started: that is up to the
// application, which knows the namespaces to watch.
type Session struct {
	name    ClusterName
	context string
	server  string
	health  *HealthTracker
	// life ends when the session is closed: it cancels dials in flight.
	life    context.Context
	endLife context.CancelFunc

	mx      sync.RWMutex
	conn    client.Connection
	factory *watch.Factory
	lastErr error
	closed  bool
}

func newSession(name ClusterName, ctx, server string, failAfter int) *Session {
	life, end := context.WithCancel(context.Background())

	return &Session{
		name:    name,
		context: ctx,
		server:  server,
		health:  NewHealthTracker(failAfter),
		life:    life,
		endLife: end,
	}
}

// bind returns a context that is also done once the session is closed.
func (s *Session) bind(ctx context.Context) (context.Context, context.CancelFunc) {
	c, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(s.life, cancel)

	return c, func() {
		stop()
		cancel()
	}
}

// Done is closed once the session is closed.
func (s *Session) Done() <-chan struct{} { return s.life.Done() }

// Name returns the cluster name.
func (s *Session) Name() ClusterName { return s.name }

// Context returns the kube context the session is pinned to.
func (s *Session) Context() string { return s.context }

// Conn returns the cluster connection or nil if the cluster was never reached.
func (s *Session) Conn() client.Connection {
	s.mx.RLock()
	defer s.mx.RUnlock()

	return s.conn
}

// Factory returns the informer factory or nil if the cluster was never reached.
func (s *Session) Factory() *watch.Factory {
	s.mx.RLock()
	defer s.mx.RUnlock()

	return s.factory
}

// Meta returns the resource metadata bound to the session's factory. When the
// session is not connected, it holds the static entries only.
func (s *Session) Meta() *dao.Meta {
	s.mx.RLock()
	defer s.mx.RUnlock()

	if s.factory == nil {
		return dao.MetaFor(nil)
	}

	return dao.MetaFor(s.factory)
}

// Activate starts the session's factory for the given namespace and loads the
// resource metadata of its cluster. It returns false when the session is not
// connected. A metadata failure is logged and leaves the session active.
func (s *Session) Activate(ns string) bool {
	f := s.Factory()
	if f == nil {
		return false
	}
	f.Terminate()
	f.Start(ns)
	if err := s.Meta().LoadResources(f); err != nil {
		slog.Warn("Unable to load resources", slogs.Context, s.context, slogs.Error, err)
	}

	return true
}

// Health returns the current health.
func (s *Session) Health() Health { return s.health.State() }

// Failures returns the current count of consecutive failed health checks.
func (s *Session) Failures() int { return s.health.Failures() }

// Err returns the last dial or connectivity error, if any.
func (s *Session) Err() error {
	s.mx.RLock()
	defer s.mx.RUnlock()

	return s.lastErr
}

var errUnreachable = errors.New("connectivity check failed")

// Check verifies the cluster is reachable and feeds the health tracker. A
// session that was never connected is left as it is: use Fleet.Redial.
func (s *Session) Check() Health {
	conn := s.Conn()
	if conn == nil {
		return s.Health()
	}
	ok := conn.CheckConnectivity()
	st, _ := s.health.Observe(ok)

	s.mx.Lock()
	if ok {
		s.lastErr = nil
	} else {
		s.lastErr = errUnreachable
	}
	s.mx.Unlock()

	return st
}

// Close terminates the factory and releases the resource metadata. The
// connection and factory are no longer reachable from the session afterwards.
func (s *Session) Close() {
	s.mx.Lock()
	f := s.factory
	s.conn, s.factory, s.closed = nil, nil, true
	s.mx.Unlock()
	s.endLife()

	if f != nil {
		f.Terminate()
		dao.ReleaseMeta(f)
	}
}

// connect installs a freshly dialed connection. A previous factory is
// terminated. It returns false if the session was closed meanwhile.
func (s *Session) connect(conn client.Connection, f *watch.Factory) bool {
	s.mx.Lock()
	if s.closed {
		s.mx.Unlock()
		return false
	}
	old := s.factory
	s.conn, s.factory, s.lastErr = conn, f, nil
	s.mx.Unlock()

	s.health.Observe(true)
	if old != nil && old != f {
		old.Terminate()
		dao.ReleaseMeta(old)
	}

	return true
}

// fail records that the cluster could not be reached.
func (s *Session) fail(err error) {
	s.mx.Lock()
	s.lastErr = err
	s.mx.Unlock()
	s.health.Fail()
}

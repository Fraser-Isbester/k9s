// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/watch"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// errNoSession indicates the app has no session to act on: it runs without a
// usable fleet, as in tests or before any cluster is reachable.
var errNoSession = errors.New("no cluster is connected")

// rowRef is a row path resolved to the cluster that owns it.
type rowRef struct {
	// Path is the plain ns/name path, without any cluster qualifier.
	Path string
	// Cluster is the name of the cluster the row belongs to, blank when the
	// row path was not qualified.
	Cluster string
	// Context is the kube context to talk to the cluster with.
	Context string
	// Session is the cluster session. It is nil when the app runs without a fleet.
	Session *fleet.Session
	Factory *watch.Factory
	Conn    client.Connection
}

// clusterOf splits a possibly cluster qualified row path. This is the one place
// views take a path apart.
func clusterOf(path string) (cluster, plain string) {
	return client.SplitClusterFQN(path)
}

// displayPath renders a possibly qualified path for humans, naming the cluster
// as the user knows it: by its alias, if it has one.
func (a *App) displayPath(path string) string {
	c, p := clusterOf(path)
	if c == "" {
		return p
	}

	return p + "@" + a.clusterLabel(c)
}

// isFleet returns true if the app is connected to more than one cluster.
func (a *App) isFleet() bool {
	return a.fleet != nil && len(a.fleet.Sessions()) > 1
}

// resolve maps a possibly cluster qualified row path to the session that owns
// it and the plain ns/name path. An unqualified path belongs to the current
// context's session, or else to the only session there is: it never goes to
// another cluster because the current one is unhealthy. An unknown cluster, or
// a session that has no connection, is an error, and so is a group row, see
// client.GroupRowError.
func (a *App) resolve(path string) (*fleet.Session, string, error) {
	if client.IsGroupFQN(path) {
		// A row standing for several clusters has none to go to: it is never
		// given to the current context.
		return nil, client.GroupPath(path), &client.GroupRowError{ID: path}
	}
	cluster, plain := clusterOf(path)
	if a.fleet == nil {
		return nil, plain, errNoSession
	}

	var s *fleet.Session
	if cluster == "" {
		if s = a.currentSession(); s == nil {
			// A fleet of one has no other cluster this could be mistaken for.
			if ss := a.fleet.Sessions(); len(ss) == 1 {
				s = ss[0]
			} else {
				return nil, plain, errNoSession
			}
		}
	} else {
		var ok bool
		if s, ok = a.fleet.Get(fleet.ClusterName(cluster)); !ok {
			return nil, plain, fmt.Errorf("unknown cluster %q", cluster)
		}
	}
	if s.Conn() == nil || s.Factory() == nil {
		return s, plain, fmt.Errorf("cluster %q is not connected%s", s.Name(), reasonOf(s))
	}
	// Single cluster mode keeps going on a cluster that fails its checks: it
	// is the only one there is. With several, don't act on one that is down.
	if a.multiCluster() && s.Health() == fleet.Failed {
		return s, plain, fmt.Errorf("cluster %q is unreachable%s", s.Name(), reasonOf(s))
	}

	return s, plain, nil
}

func reasonOf(s *fleet.Session) string {
	if err := s.Err(); err != nil {
		return ": " + shorten(err.Error())
	}

	return ""
}

// ref resolves a row path for an action. An app that has no fleet at all acts
// on its own connection, for unqualified paths.
func (a *App) ref(path string) (rowRef, error) {
	s, plain, err := a.resolve(path)
	if err != nil {
		cluster, _ := clusterOf(path)
		if cluster == "" && errors.Is(err, errNoSession) && a.factory != nil {
			return rowRef{
				Path:    plain,
				Context: a.Config.K9s.ActiveContextName(),
				Factory: a.factory,
				Conn:    a.Conn(),
			}, nil
		}

		return rowRef{Path: plain, Cluster: cluster}, err
	}
	cluster, _ := clusterOf(path)

	return rowRef{
		Path:    plain,
		Cluster: cluster,
		Context: s.Context(),
		Session: s,
		Factory: s.Factory(),
		Conn:    s.Conn(),
	}, nil
}

// factoryFor returns the factory of the cluster owning a row, and the plain path.
func (a *App) factoryFor(path string) (*watch.Factory, string, error) {
	r, err := a.ref(path)
	if err != nil {
		return nil, r.Path, err
	}

	return r.Factory, r.Path, nil
}

// connFor returns the connection of the cluster owning a row, and the plain path.
func (a *App) connFor(path string) (client.Connection, string, error) {
	r, err := a.ref(path)
	if err != nil {
		return nil, r.Path, err
	}

	return r.Conn, r.Path, nil
}

// accessorFor returns a DAO for gvr bound to the cluster owning a row.
func (a *App) accessorFor(gvr *client.GVR, path string) (dao.Accessor, rowRef, error) {
	r, err := a.ref(path)
	if err != nil {
		return nil, r, err
	}
	acc, err := dao.AccessorFor(r.Factory, gvr)

	return acc, r, err
}

// currentName returns the name of the current context's cluster, blank if
// there is none.
func (a *App) currentName() string {
	if s := a.currentSession(); s != nil {
		return string(s.Name())
	}

	return ""
}

// isCurrentPath returns true if a row path lives on the current context's
// cluster.
func (a *App) isCurrentPath(path string) bool {
	cluster, _ := clusterOf(path)

	return !client.IsGroupFQN(path) && (cluster == "" || cluster == a.currentName())
}

// notSupportedMsg is what a blocked action says.
func notSupportedMsg(action string) string {
	return action + " is not supported across clusters yet"
}

// currentOnly gates an action that can only run against the current context's
// cluster.
// It returns true if every path lives there. Otherwise it flashes an error and
// returns false: the caller must then do nothing.
func (a *App) currentOnly(action string, paths ...string) bool {
	if i := slices.IndexFunc(paths, client.IsGroupFQN); i >= 0 {
		a.Flash().Err(&client.GroupRowError{ID: paths[i], Action: action})

		return false
	}
	if !slices.ContainsFunc(paths, func(p string) bool { return !a.isCurrentPath(p) }) {
		return true
	}
	a.Flash().Err(errors.New(notSupportedMsg(action)))

	return false
}

// withAction tells what was asked of a group row, if err is the refusal of it.
func withAction(err error, action string) error {
	var gre *client.GroupRowError
	if errors.As(err, &gre) && gre.Action == "" {
		return &client.GroupRowError{ID: gre.ID, Action: action}
	}

	return err
}

// readOnlyErr returns an error if the context a session talks to is read-only.
func (a *App) readOnlyErr(action, ctx string) error {
	if a.Config.IsReadOnlyFor(ctx) {
		return fmt.Errorf("%s refused: context %q is read-only", action, ctx)
	}

	return nil
}

// readOnlyRefusal returns the refusal of an action on rows of a read-only
// context, naming it. Actions that ask for a confirmation check it first: the
// dialog must not offer what would be refused once confirmed.
func (a *App) readOnlyRefusal(action string, paths ...string) error {
	for _, g := range a.groupByCluster(paths) {
		if errors.Is(g.err, client.ErrGroupRow) {
			// No dialog is to offer what can't be done to a row of every cluster.
			return withAction(g.err, action)
		}
		if g.err != nil {
			// Reported by the action itself, with the cluster it concerns.
			continue
		}
		if err := a.readOnlyErr(action, g.ref.Context); err != nil {
			return err
		}
	}

	return nil
}

// refuseReadOnly flashes the refusal of an action on rows of a read-only
// context and reports whether it did: the caller must then do nothing.
func (a *App) refuseReadOnly(action string, paths ...string) bool {
	err := a.readOnlyRefusal(action, paths...)
	if err != nil {
		a.Flash().Err(err)
	}

	return err != nil
}

// mutate resolves a row for an action that changes the cluster, and makes sure
// the row's context may be written to.
func (a *App) mutate(action, path string) (rowRef, error) {
	r, err := a.ref(path)
	if err != nil {
		return r, err
	}

	return r, a.readOnlyErr(action, r.Context)
}

// dangerousErr refuses a plugin that is flagged dangerous on a read-only row.
func (a *App) dangerousErr(action, path string) error {
	r, err := a.ref(path)
	if err != nil {
		return err
	}

	return a.readOnlyErr(action, r.Context)
}

// pathGroup is the paths of a selection that live on the same cluster.
type pathGroup struct {
	ref   rowRef
	err   error
	paths []string
}

// groupByCluster splits a selection per owning cluster, in selection order. A
// cluster that can't be resolved is reported through the err of its group.
func (a *App) groupByCluster(paths []string) []*pathGroup {
	var (
		gg  []*pathGroup
		idx = make(map[string]*pathGroup)
	)
	for _, p := range paths {
		cluster, _ := clusterOf(p)
		switch {
		case client.IsGroupFQN(p):
			// It is on no cluster, least of all on the current context's.
			cluster = client.GroupSep
		case cluster == "":
			cluster = a.currentName()
		}
		g, ok := idx[cluster]
		if !ok {
			g = &pathGroup{}
			g.ref, g.err = a.ref(p)
			idx[cluster] = g
			gg = append(gg, g)
		}
		g.paths = append(g.paths, p)
	}

	return gg
}

// label names the cluster a group lives on.
func (g *pathGroup) label() string {
	switch {
	case g.ref.Cluster != "":
		return g.ref.Cluster
	case g.ref.Context != "":
		return g.ref.Context
	default:
		return "current context"
	}
}

// fleetCtx adds the fleet to a model context, if there is a fleet to merge.
func (a *App) fleetCtx(ctx context.Context) context.Context {
	if a.isFleet() {
		ctx = context.WithValue(ctx, internal.KeyFleet, a.fleet)
		ctx = a.groupCtx(ctx)
	}

	return ctx
}

// errClusterUnavailable says a cluster a view is bound to has no session, or
// none that can serve requests.
func errClusterUnavailable(cluster string) error {
	return fmt.Errorf("cluster %q is not available", cluster)
}

// sessionFactory returns the factory views of a cluster work with: the app's
// if the cluster is blank, else the cluster's own. A cluster that can't be
// found is an error: what a view bound to a cluster shows must never come from
// another one.
func (a *App) sessionFactory(cluster string) (*watch.Factory, error) {
	if cluster == "" {
		return a.factory, nil
	}
	if a.fleet != nil {
		if s, ok := a.fleet.Get(fleet.ClusterName(cluster)); ok && s.Factory() != nil {
			return s.Factory(), nil
		}
	}

	return nil, errClusterUnavailable(cluster)
}

// pinned wraps a context function so the context it builds is pinned to a
// cluster: the table fed by it only lists that cluster.
func pinned(cluster string, f ContextFunc) ContextFunc {
	return func(ctx context.Context) context.Context {
		if f != nil {
			ctx = f(ctx)
		}
		if cluster != "" {
			ctx = context.WithValue(ctx, internal.KeyClusterPin, cluster)
		}

		return ctx
	}
}

// canListAnywhere checks the user may list a resource in a namespace. A fleet
// wide namespace need not exist everywhere: it is enough that a ready cluster
// lets the user list there.
func (a *App) canListAnywhere(ns string, gvr *client.GVR) error {
	if !a.isFleet() {
		_, err := a.factory.CanForResource(ns, gvr, client.ListAccess)

		return err
	}

	var first error
	for _, s := range a.fleet.Ready() {
		f := s.Factory()
		if f == nil {
			continue
		}
		_, err := f.CanForResource(ns, gvr, client.ListAccess)
		if err == nil {
			return nil
		}
		if first == nil {
			first = err
		}
	}
	if first == nil {
		first = fmt.Errorf("no cluster is ready to list %s", gvr)
	}

	return first
}

// rowConfig returns the configuration of the connection to the cluster owning a
// row: it names the context, cluster and user the row is reached with. A row
// whose cluster can't be resolved is an error: its identity must never be that
// of another cluster.
func (a *App) rowConfig(path string) (*client.Config, error) {
	r, err := a.ref(path)
	if err != nil {
		if cluster, _ := clusterOf(path); cluster == "" && errors.Is(err, errNoSession) && a.Conn() != nil {
			// No fleet at all: the app's own connection is the only one there is.
			return a.Conn().Config(), nil
		}

		return nil, err
	}
	if r.Conn == nil {
		return nil, errClusterUnavailable(r.Cluster)
	}

	return r.Conn.Config(), nil
}

// perRow runs f on each row of a selection that changes the cluster, once the
// rows are grouped per owning cluster. A cluster that can't be reached, or that
// must not be written to, is not touched and is reported once. The paths f
// handled are returned, along with what went wrong, cluster by cluster.
func (a *App) perRow(action string, paths []string, f func(r rowRef, path string) error) (done []string, errs []error) {
	for _, g := range a.groupByCluster(paths) {
		err := g.err
		if err == nil {
			err = a.readOnlyErr(action, g.ref.Context)
		}
		if errors.Is(err, client.ErrGroupRow) {
			errs = append(errs, withAction(err, action))
			continue
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", a.clusterLabel(g.label()), err))
			continue
		}
		for _, p := range g.paths {
			r := g.ref
			r.Path = client.PlainPath(p)
			if err := f(r, p); err != nil {
				errs = append(errs, fmt.Errorf("%s: %w", a.displayPath(p), err))
				continue
			}
			done = append(done, p)
		}
	}

	return done, errs
}

// joinErrs renders the failures of a batch for a flash message.
func joinErrs(errs []error) string {
	ss := make([]string, len(errs))
	for i, e := range errs {
		ss[i] = e.Error()
	}

	return strings.Join(ss, "; ")
}

// resMetaOf returns the resource metadata of a cluster, which is the app's if
// the cluster is blank. A cluster that is not part of the fleet is an error:
// what it holds is not what the current context knows.
func (a *App) resMetaOf(cluster string) (*dao.Meta, error) {
	if cluster == "" {
		return a.resMeta(), nil
	}
	if a.fleet != nil {
		if s, ok := a.fleet.Get(fleet.ClusterName(cluster)); ok {
			return s.Meta(), nil
		}
	}

	return nil, errClusterUnavailable(cluster)
}

// metaFor returns what a cluster knows of a resource. Without a cluster, the
// current context has the first word, then the other clusters that are ready: a
// resource, a custom one say, may be known to some of them only.
func (a *App) metaFor(gvr *client.GVR, cluster string) (*metav1.APIResource, error) {
	if cluster != "" {
		m, err := a.resMetaOf(cluster)
		if err != nil {
			return nil, err
		}

		return m.MetaFor(gvr)
	}
	meta, err := a.resMeta().MetaFor(gvr)
	if err == nil || !a.isFleet() {
		return meta, err
	}
	for _, s := range a.fleet.Ready() {
		if m, e := s.Meta().MetaFor(gvr); e == nil {
			return m, nil
		}
	}

	return nil, err
}

// isNamespaced tells if a resource is namespaced, as the clusters that know it say.
func (a *App) isNamespaced(gvr *client.GVR) (bool, error) {
	meta, err := a.metaFor(gvr, "")
	if err != nil {
		return false, err
	}

	return meta.Namespaced, nil
}

// crdGVR finds the resource a custom resource definition declares, on a cluster.
func (a *App) crdGVR(cluster, crd string) (*client.GVR, error) {
	m, err := a.resMetaOf(cluster)
	if err != nil {
		return nil, err
	}
	for _, gvr := range m.AllGVRs() {
		meta, err := m.MetaFor(gvr)
		if err != nil || !dao.IsCRD(meta) {
			continue
		}
		if meta.Name+"."+meta.Group == crd {
			return gvr, nil
		}
	}

	return nil, fmt.Errorf("custom resource %q not found on cluster %q", crd, cluster)
}

// currentTag names the current context in fleet mode, for the title of a view
// that only ever shows the current context's cluster. It is blank with a single cluster.
func (a *App) currentTag() string {
	if !a.multiCluster() {
		return ""
	}

	return a.clusterLabel("")
}

// singleClusterGVRs are the views that show the current context's cluster only.
var singleClusterGVRs = []*client.GVR{
	client.HmhGVR, client.WkGVR,
	client.BeGVR, client.PolGVR, client.DirGVR, client.ScnGVR,
}

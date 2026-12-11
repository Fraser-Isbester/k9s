// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/slogs"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	di "k8s.io/client-go/dynamic/dynamicinformer"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/tools/cache"
)

const (
	defaultResync         = 10 * time.Minute
	defaultWaitTime       = 500 * time.Millisecond
	defaultMaxNSFactories = 16
)

// Factory tracks various resource informers.
type Factory struct {
	factories  map[string]di.DynamicSharedInformerFactory
	nsStops    map[string]chan struct{}
	nsLRU      []string
	maxNS      int
	rbac       *rbacCache
	client     client.Connection
	stopChan   chan struct{}
	forwarders Forwarders
	mx         sync.RWMutex
	// metas are the watches of metadata, see SubscribeMeta.
	mmx   sync.Mutex
	metas map[string]*metaWatch
	// reads holds the informers List read from, by resource and namespace:
	// what was read of one that had not synced was not all of it.
	reads map[readKey]informers.GenericInformer
	// stops counts terminations, under mx: a dial that one overtakes must not
	// leave informers behind it.
	stops uint64
	// gen counts terminations, subs the live subscriptions, see Subscribe.
	gen  atomic.Uint64
	subs atomic.Int64
}

// NewFactory returns a new informers factory.
func NewFactory(clt client.Connection) *Factory {
	return &Factory{
		client:     clt,
		factories:  make(map[string]di.DynamicSharedInformerFactory),
		nsStops:    make(map[string]chan struct{}),
		maxNS:      defaultMaxNSFactories,
		rbac:       newRBACCache(defaultRBACTtl),
		forwarders: NewForwarders(),
	}
}

// Start initializes the informers until caller terminates the factory.
func (f *Factory) Start(ns string) {
	f.mx.Lock()
	slog.Debug("Factory started", slogs.Namespace, ns)
	if f.stopChan == nil {
		f.stopChan = make(chan struct{})
	}
	type entry struct {
		ns     string
		fac    di.DynamicSharedInformerFactory
		stopCh chan struct{}
	}
	entries := make([]entry, 0, len(f.factories))
	for k, fac := range f.factories {
		entries = append(entries, entry{
			ns:     k,
			fac:    fac,
			stopCh: f.stopChanForLocked(k),
		})
	}
	f.mx.Unlock()

	for _, e := range entries {
		slog.Debug("Starting factory for ns", slogs.Namespace, e.ns)
		e.fac.Start(e.stopCh)
	}
}

// Terminate terminates all watchers and forwards.
func (f *Factory) Terminate() {
	f.mx.Lock()
	defer f.mx.Unlock()

	f.gen.Add(1)
	f.stops++
	f.stopMetas()
	f.rbac.clear()
	if f.stopChan != nil {
		close(f.stopChan)
		f.stopChan = nil
	}
	for k, ch := range f.nsStops {
		close(ch)
		delete(f.nsStops, k)
	}
	f.nsLRU = nil
	clear(f.reads)
	for k := range f.factories {
		delete(f.factories, k)
	}
	f.forwarders.DeleteAll()
}

// ClearRBACCache drops all cached CanI authorization decisions.
func (f *Factory) ClearRBACCache() {
	f.rbac.clear()
}

func (f *Factory) canI(ns string, gvr *client.GVR, name string, verbs []string) (bool, error) {
	k := makeRBACKey(ns, gvr, name, verbs)
	if allowed, ok := f.rbac.get(k); ok {
		return allowed, nil
	}
	allowed, err := f.client.CanI(ns, gvr, name, verbs)
	if err != nil {
		return false, err
	}
	f.rbac.set(k, allowed)
	return allowed, nil
}

// List returns a resource collection.
func (f *Factory) List(gvr *client.GVR, ns string, wait bool, lbls labels.Selector) ([]runtime.Object, error) {
	if client.IsAllNamespace(ns) {
		ns = client.BlankNamespace
	}
	inf, err := f.readInformer(gvr, ns)
	if err != nil {
		return nil, err
	}

	// Sampled before reading: a cache that syncs meanwhile has not been read
	// whole, and its answer must not pass for the synced one.
	synced := inf.Informer().HasSynced()
	var oo []runtime.Object
	if client.IsClusterScoped(ns) {
		oo, err = inf.Lister().List(lbls)
	} else {
		oo, err = inf.Lister().ByNamespace(ns).List(lbls)
	}
	if !wait || synced {
		return oo, err
	}

	waitForInformer(inf)
	if client.IsClusterScoped(ns) {
		return inf.Lister().List(lbls)
	}
	return inf.Lister().ByNamespace(ns).List(lbls)
}

// readKey names what a List read.
type readKey struct{ gvr, ns string }

// readTries bounds how often a read is taken again after its informer was
// stopped under it.
const readTries = 3

// readInformer returns the informer a listing of ns reads, noted as read. An
// informer that a termination or an eviction stopped between its making and
// its noting is not noted: it would never sync, and hold every later listing
// back. The read is taken again, from an informer that lives.
func (f *Factory) readInformer(gvr *client.GVR, ns string) (informers.GenericInformer, error) {
	for range readTries {
		gen := f.gen.Load()
		inf, err := f.CanForResource(ns, gvr, client.ListAccess)
		if err != nil {
			return nil, err
		}
		if f.noteRead(gvr, ns, inf, gen) {
			return inf, nil
		}
	}

	return nil, errTerminated
}

// noteRead records the informer a listing read, unless informers were stopped
// since gen was taken. Both happen under mx, so the two cannot interleave.
func (f *Factory) noteRead(gvr *client.GVR, ns string, inf informers.GenericInformer, gen uint64) bool {
	f.mx.Lock()
	defer f.mx.Unlock()
	if f.gen.Load() != gen {
		return false
	}
	if f.reads == nil {
		f.reads = make(map[readKey]informers.GenericInformer)
	}
	f.reads[readKey{gvr: gvr.String(), ns: ns}] = inf

	return true
}

// ReadState names the cache the last List of the resource in ns read from,
// nil when there is none, and tells if it is synced now. The name is the same
// for as long as the cache is: one made anew has another. Other namespaces are
// not asked: one that cannot fill says nothing of this one. It creates no
// informer, unlike HasSynced, and so can be asked of a resource that has none.
func (f *Factory) ReadState(gvr *client.GVR, ns string) (read any, synced bool) {
	if client.IsAllNamespace(ns) {
		ns = client.BlankNamespace
	}
	f.mx.RLock()
	defer f.mx.RUnlock()
	inf, ok := f.reads[readKey{gvr: gvr.String(), ns: ns}]
	if !ok {
		return nil, false
	}

	return inf, inf.Informer().HasSynced()
}

// HasSynced checks if given informer is up to date.
func (f *Factory) HasSynced(gvr *client.GVR, ns string) (bool, error) {
	inf, err := f.CanForResource(ns, gvr, client.ListAccess)
	if err != nil {
		return false, err
	}

	return inf.Informer().HasSynced(), nil
}

// Get retrieves a given resource.
func (f *Factory) Get(gvr *client.GVR, fqn string, wait bool, _ labels.Selector) (runtime.Object, error) {
	fqn, err := client.LocalPath(f.client, fqn)
	if err != nil {
		return nil, err
	}
	ns, n := namespaced(fqn)
	if client.IsAllNamespace(ns) {
		ns = client.BlankNamespace
	}

	inf, err := f.CanForInstance(fqn, gvr, []string{client.GetVerb})
	if err != nil {
		return nil, err
	}
	fromCache := func() (runtime.Object, error) {
		if client.IsClusterScoped(ns) {
			return inf.Lister().Get(n)
		}

		return inf.Lister().ByNamespace(ns).Get(n)
	}
	synced := inf.Informer().HasSynced() // Sampled before reading, as in List.
	o, err := fromCache()
	if synced || (!wait && err == nil) {
		return o, err
	}
	if wait {
		waitForInformer(inf)
		if inf.Informer().HasSynced() {
			return fromCache()
		}
	}

	// A cache that is still filling can't tell an object is missing: ask the
	// api server.
	dial, err := f.client.DynDial()
	if err != nil {
		return nil, err
	}
	if client.IsClusterScoped(ns) {
		return dial.Resource(gvr.GVR()).Get(context.Background(), n, metav1.GetOptions{})
	}

	return dial.Resource(gvr.GVR()).Namespace(ns).Get(context.Background(), n, metav1.GetOptions{})
}

// WaitForCacheSyncContext waits for the informer cache for ns (or the
// cluster-wide cache backing it) to sync, returning early when ctx is
// canceled or the factory is terminated. It never holds f.mx while waiting.
func (f *Factory) WaitForCacheSyncContext(ctx context.Context, ns string) bool {
	if client.IsClusterWide(ns) {
		ns = client.BlankNamespace
	}

	f.mx.Lock()
	fac, ok := f.factories[ns]
	actualNS := ns
	if !ok && ns != client.BlankNamespace {
		fac, ok = f.factories[client.BlankNamespace]
		actualNS = client.BlankNamespace
	}
	var stopCh chan struct{}
	if ok {
		stopCh = f.stopChanForLocked(actualNS)
	}
	f.mx.Unlock()

	if !ok || fac == nil {
		return false
	}

	done := make(chan struct{})
	exited := make(chan struct{})
	go func() {
		defer close(done)
		select {
		case <-ctx.Done():
		case <-stopCh:
		case <-exited:
		}
	}()
	res := fac.WaitForCacheSync(done)
	close(exited)

	if ctx.Err() != nil || len(res) == 0 {
		return false
	}
	for _, synced := range res {
		if !synced {
			return false
		}
	}
	return true
}

// waitForInformer gives the informer that is read a moment to sync. It is the
// informer that is waited for, not a factory of its namespace: resources of a
// namespace may be on different factories, and another one being synced says
// nothing of this one.
func waitForInformer(inf informers.GenericInformer) {
	ctx, cancel := context.WithTimeout(context.Background(), defaultWaitTime)
	defer cancel()
	cache.WaitForCacheSync(ctx.Done(), inf.Informer().HasSynced)
}

// WaitForCacheSync waits for all factories to update their cache.
func (f *Factory) WaitForCacheSync() {
	type entry struct {
		ns     string
		fac    di.DynamicSharedInformerFactory
		stopCh chan struct{}
	}
	f.mx.Lock()
	entries := make([]entry, 0, len(f.factories))
	for ns, fac := range f.factories {
		entries = append(entries, entry{
			ns:     ns,
			fac:    fac,
			stopCh: f.stopChanForLocked(ns),
		})
	}
	f.mx.Unlock()

	for _, e := range entries {
		m := e.fac.WaitForCacheSync(e.stopCh)
		for k, v := range m {
			slog.Debug("CACHE `%q Loaded %t:%s",
				slogs.Namespace, e.ns,
				slogs.ResGrpVersion, v,
				slogs.ResKind, k,
			)
		}
	}
}

// Client return the factory connection.
func (f *Factory) Client() client.Connection {
	return f.client
}

// FactoryFor returns a factory for a given namespace.
func (f *Factory) FactoryFor(ns string) di.DynamicSharedInformerFactory {
	f.mx.RLock()
	defer f.mx.RUnlock()

	return f.factories[ns]
}

// SetActiveNS sets the active namespace.
func (f *Factory) SetActiveNS(ns string) error {
	if f.isClusterWide() {
		return nil
	}
	_, _, err := f.ensureFactory(ns)
	return err
}

func (f *Factory) isClusterWide() bool {
	f.mx.RLock()
	defer f.mx.RUnlock()
	_, ok := f.factories[client.BlankNamespace]

	return ok
}

// CanForResource returns an informer if the user has access.
func (f *Factory) CanForResource(ns string, gvr *client.GVR, verbs []string) (informers.GenericInformer, error) {
	var resName string
	if gvr == client.NsGVR {
		resName = ns
	}
	auth, err := f.canI(ns, gvr, resName, verbs)
	if err != nil {
		return nil, err
	}
	if !auth {
		return nil, fmt.Errorf("%v access denied on resource %q:%q", verbs, ns, gvr)
	}

	// Namespaces are cluster-scoped; always use cluster scope for the informer.
	if gvr == client.NsGVR {
		ns = client.ClusterScope
	}

	return f.ForResource(ns, gvr)
}

// CanForInstance returns an informer if the user has access.
func (f *Factory) CanForInstance(fqn string, gvr *client.GVR, verbs []string) (informers.GenericInformer, error) {
	fqn, err := client.LocalPath(f.client, fqn)
	if err != nil {
		return nil, err
	}
	ns, n := namespaced(fqn)
	if client.IsAllNamespace(ns) {
		ns = client.BlankNamespace
	}

	// For namespace resources, use the resource name as the namespace for RBAC
	// (RoleBindings within that namespace can grant permissions),
	// but keep the original ns for the informer since namespaces are cluster-scoped.
	authNs := ns
	if gvr == client.NsGVR {
		authNs = n
	}

	auth, err := f.canI(authNs, gvr, n, verbs)
	if err != nil {
		return nil, err
	}
	if !auth {
		return nil, fmt.Errorf("%v access denied on resource %q:%q", verbs, authNs, gvr)
	}

	return f.ForResource(ns, gvr)
}

// ForResource returns an informer for a given resource.
// When cluster-wide list/watch is permitted, it prefers the shared
// cluster-scoped informer so namespace switches never create new watches.
func (f *Factory) ForResource(ns string, gvr *client.GVR) (informers.GenericInformer, error) {
	if client.IsClusterWide(ns) {
		ns = client.BlankNamespace
	}
	// Asked of this resource, not of the factory: that pods can be listed
	// everywhere says nothing of secrets, whose cluster-wide informer would be
	// refused and stay empty.
	if ns != client.BlankNamespace {
		if allowed, err := f.canI(client.BlankNamespace, gvr, "", client.MonitorAccess); err == nil && allowed {
			ns = client.BlankNamespace
		}
	}

	fact, stopCh, err := f.ensureFactory(ns)
	if err != nil {
		return nil, err
	}
	inf := fact.ForResource(gvr.GVR())
	if inf == nil {
		slog.Error("No informer found",
			slogs.GVR, gvr,
			slogs.Namespace, ns,
		)
		return inf, nil
	}

	if stopCh != nil {
		fact.Start(stopCh)
	}

	return inf, nil
}

// stopChanForLocked returns the channel that stops the informers of ns. The
// caller holds f.mx for writing: a factory read before Start still gets a
// channel, so that its informers run and Terminate can stop them.
func (f *Factory) stopChanForLocked(ns string) chan struct{} {
	if ns != client.BlankNamespace {
		if ch, ok := f.nsStops[ns]; ok {
			return ch
		}
	}
	if f.stopChan == nil {
		f.stopChan = make(chan struct{})
	}
	return f.stopChan
}

func (f *Factory) touchLRULocked(ns string) {
	for i, k := range f.nsLRU {
		if k == ns {
			f.nsLRU = append(f.nsLRU[:i], f.nsLRU[i+1:]...)
			f.nsLRU = append(f.nsLRU, ns)
			return
		}
	}
	f.nsLRU = append(f.nsLRU, ns)
}

// errTerminated is returned to a read that a termination overtook.
var errTerminated = errors.New("watch factory was terminated")

func (f *Factory) ensureFactory(ns string) (di.DynamicSharedInformerFactory, chan struct{}, error) {
	if client.IsClusterWide(ns) {
		ns = client.BlankNamespace
	}

	f.mx.Lock()
	if fac, ok := f.factories[ns]; ok {
		if ns != client.BlankNamespace {
			f.touchLRULocked(ns)
		}
		stopCh := f.stopChanForLocked(ns)
		f.mx.Unlock()
		return fac, stopCh, nil
	}
	stops := f.stops
	f.mx.Unlock()

	dial, err := f.client.DynDial()
	if err != nil {
		return nil, nil, err
	}

	f.mx.Lock()
	defer f.mx.Unlock()
	if f.stops != stops {
		// Terminated while dialing: informers started now would outlive the
		// session they were asked for.
		return nil, nil, errTerminated
	}
	if fac, ok := f.factories[ns]; ok {
		if ns != client.BlankNamespace {
			f.touchLRULocked(ns)
		}
		return fac, f.stopChanForLocked(ns), nil
	}
	if ns != client.BlankNamespace {
		if f.maxNS > 0 && len(f.nsLRU) >= f.maxNS {
			evict := f.nsLRU[0]
			f.nsLRU = f.nsLRU[1:]
			if ch, ok := f.nsStops[evict]; ok {
				close(ch)
				delete(f.nsStops, evict)
			}
			delete(f.factories, evict)
			// Its informers are stopped, and will not sync.
			for k := range f.reads {
				if k.ns == evict {
					delete(f.reads, k)
				}
			}
			// Its subscriptions went with it: whoever watches rebinds.
			f.gen.Add(1)
		}
		f.nsStops[ns] = make(chan struct{})
		f.nsLRU = append(f.nsLRU, ns)
	}

	f.factories[ns] = di.NewFilteredDynamicSharedInformerFactory(
		dial,
		defaultResync,
		ns,
		nil,
	)

	return f.factories[ns], f.stopChanForLocked(ns), nil
}

// AddForwarder registers a new portforward for a given container.
func (f *Factory) AddForwarder(pf Forwarder) {
	f.mx.Lock()
	defer f.mx.Unlock()

	f.forwarders[pf.ID()] = pf
}

// DeleteForwarder deletes portforward for a given container. A path qualified
// for another cluster is refused: this factory's forwards are its cluster's.
func (f *Factory) DeleteForwarder(path string) error {
	path, err := client.LocalPath(f.client, path)
	if err != nil {
		slog.Warn("Refusing to delete portforward", slogs.Error, err)
		return err
	}
	f.mx.Lock()
	count := f.forwarders.Kill(path)
	f.mx.Unlock()
	slog.Warn("Deleted portforward",
		slogs.Count, count,
		slogs.GVR, path,
	)

	return nil
}

// ForwarderHolding returns the forward that holds a local port on an address, if any.
func (f *Factory) ForwarderHolding(localPort, address string) (Forwarder, bool) {
	f.mx.RLock()
	defer f.mx.RUnlock()

	return f.forwarders.Holding(localPort, address)
}

// Forwarders returns a snapshot of all portforwards. The snapshot is the
// caller's: forwards added or removed later don't show in it.
func (f *Factory) Forwarders() Forwarders {
	f.mx.RLock()
	defer f.mx.RUnlock()

	ff := make(Forwarders, len(f.forwarders))
	for k, v := range f.forwarders {
		ff[k] = v
	}

	return ff
}

// ForwarderFor returns a portforward for a given container or nil if none exists.
func (f *Factory) ForwarderFor(path string) (Forwarder, bool) {
	path, err := client.LocalPath(f.client, path)
	if err != nil {
		return nil, false
	}
	f.mx.RLock()
	defer f.mx.RUnlock()

	fwd, ok := f.forwarders[path]

	return fwd, ok
}

// ValidatePortForwards check if pods are still around for portforwards.
// BOZO!! Review!!!
func (f *Factory) ValidatePortForwards() {
	f.mx.RLock()
	snapshot := make(Forwarders, len(f.forwarders))
	for k, v := range f.forwarders {
		snapshot[k] = v
	}
	f.mx.RUnlock()

	for k, fwd := range snapshot {
		tokens := strings.Split(k, ":")
		if len(tokens) != 2 {
			slog.Error("Invalid port-forward key", slogs.Key, k)
			return
		}
		paths := strings.Split(tokens[0], "|")
		if len(paths) < 1 {
			slog.Error("Invalid port-forward path", slogs.Path, tokens[0])
		}
		o, err := f.Get(client.PodGVR, paths[0], false, labels.Everything())
		if err != nil {
			fwd.Stop()
			f.mx.Lock()
			delete(f.forwarders, k)
			f.mx.Unlock()
			continue
		}
		var pod v1.Pod
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(o.(*unstructured.Unstructured).Object, &pod); err != nil {
			continue
		}
		if pod.GetCreationTimestamp().Unix() > fwd.Age().Unix() {
			fwd.Stop()
			f.mx.Lock()
			delete(f.forwarders, k)
			f.mx.Unlock()
		}
	}
}

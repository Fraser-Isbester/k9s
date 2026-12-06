// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

const (
	networkLabel    = "topology.istio.io/network"
	regionLabel     = "topology.kubernetes.io/region"
	revisionLabel   = "istio.io/rev"
	istiodSelector  = "app=istiod"
	istiodContainer = "discovery"
	clusterIDEnv    = "CLUSTER_ID"

	// maxNodePages bounds the nodes read to find regions.
	nodePage     = 500
	maxNodePages = 20
)

var (
	deployGVR = schema.GroupVersionResource{Group: "apps", Version: "v1", Resource: "deployments"}
)

// Identity tells what a cluster is to the mesh. Every field is best effort and
// blank when its source is missing or not readable.
type Identity struct {
	// ClusterID is the Istio cluster ID, as istiod knows it.
	ClusterID string
	// Network is the Istio network of the cluster.
	Network string
	// Regions lists the distinct regions of the nodes, sorted, comma-joined.
	Regions string
	// Revisions lists the Istio revisions of istiod, sorted, comma-joined.
	Revisions string
	// Version lists the Istio versions (image tags) of istiod, sorted, comma-joined.
	Version string
}

// Identify resolves the mesh identity of a cluster. A source that is not
// there or not readable blanks its fields and nothing else. One that failed
// to answer blanks them too, and the identity comes with an error: it is what
// was resolved, and not all there is. The call returns when ctx is done with
// what was resolved by then, and ctx's error.
func Identify(ctx context.Context, f dao.Factory, rootNS string) (Identity, error) {
	var id Identity
	if f == nil || f.Client() == nil {
		return id, nil
	}
	if rootNS == "" {
		rootNS = DefaultRootNS
	}
	dial, err := f.Client().DynDial()
	if err != nil {
		return id, err
	}

	type part func(*Identity)
	parts := make(chan part, 3)
	run := func(fn func() part) {
		go func() { parts <- fn() }()
	}
	var errs []error
	fail := func(what string, err error) {
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", what, err))
		}
	}
	run(func() part {
		net, err := networkOf(ctx, f, dial, rootNS)
		return func(i *Identity) { i.Network = net; fail("network", err) }
	})
	run(func() part {
		istiod, err := istiodOf(ctx, f, dial, rootNS)
		return func(i *Identity) {
			i.ClusterID, i.Revisions, i.Version = istiod.id, istiod.revs, istiod.version
			fail("istiod", err)
		}
	})
	run(func() part {
		regions, err := regionsOf(ctx, f, dial)
		return func(i *Identity) { i.Regions = regions; fail("regions", err) }
	})
	for range 3 {
		select {
		case p := <-parts:
			p(&id)
		case <-ctx.Done():
			return id, ctx.Err()
		}
	}

	return id, errors.Join(errs...)
}

// errNoClusterID says istiod tells no cluster ID: it is not there, may not be
// read, or has none.
var errNoClusterID = errors.New("istiod tells no cluster ID")

// ClusterID resolves the Istio cluster ID of a cluster, and nothing else: only
// istiod is read. It is an error if it can't be told.
func ClusterID(ctx context.Context, f dao.Factory, rootNS string) (string, error) {
	if f == nil || f.Client() == nil {
		return "", errNoClusterID
	}
	if rootNS == "" {
		rootNS = DefaultRootNS
	}
	dial, err := f.Client().DynDial()
	if err != nil {
		return "", err
	}
	istiod, err := istiodOf(ctx, f, dial, rootNS)
	switch {
	case istiod.id != "":
		return istiod.id, nil
	case err != nil:
		return "", err
	case ctx.Err() != nil:
		return "", ctx.Err()
	}

	return "", errNoClusterID
}

// unanswered returns err unless it is an answer of its own: what is not there,
// or may not be read, is known not to be.
func unanswered(err error) error {
	if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
		return nil
	}

	return err
}

// may tells if the user may do verbs. An error is a check that was not
// answered: a no is an answer.
func may(f dao.Factory, ns string, gvr *client.GVR, name string, verbs []string) (bool, error) {
	ok, err := f.Client().CanI(ns, gvr, name, verbs)
	if errors.Is(err, client.ErrAccessDenied) {
		return false, nil
	}

	return ok && err == nil, err
}

func networkOf(ctx context.Context, f dao.Factory, dial dynamic.Interface, rootNS string) (string, error) {
	if ok, err := may(f, client.ClusterScope, client.NsGVR, rootNS, client.GetAccess); !ok {
		return "", err
	}
	o, err := dial.Resource(client.NsGVR.GVR()).Get(ctx, rootNS, metav1.GetOptions{})
	if err != nil {
		return "", unanswered(err)
	}

	return o.GetLabels()[networkLabel], nil
}

type istiodInfo struct{ id, revs, version string }

func istiodOf(ctx context.Context, f dao.Factory, dial dynamic.Interface, rootNS string) (istiodInfo, error) {
	var out istiodInfo
	if ok, err := may(f, rootNS, client.DpGVR, "", client.ListAccess); !ok {
		return out, err
	}
	ll, err := dial.Resource(deployGVR).Namespace(rootNS).List(ctx, metav1.ListOptions{LabelSelector: istiodSelector})
	if err != nil {
		return out, unanswered(err)
	}

	var ids, revs, vers []string
	for i := range ll.Items {
		d := &ll.Items[i]
		if r := d.GetLabels()[revisionLabel]; r != "" {
			revs = append(revs, r)
		}
		cc, _, _ := unstructured.NestedSlice(d.Object, "spec", "template", "spec", "containers")
		for _, c := range cc {
			cm, ok := c.(map[string]any)
			if !ok || cm["name"] != istiodContainer {
				continue
			}
			if img, ok := cm["image"].(string); ok {
				if t := imageTag(img); t != "" {
					vers = append(vers, t)
				}
			}
			ee, _ := cm["env"].([]any)
			for _, e := range ee {
				em, ok := e.(map[string]any)
				if !ok || em["name"] != clusterIDEnv {
					continue
				}
				if v, ok := em["value"].(string); ok && v != "" {
					ids = append(ids, v)
				}
			}
		}
	}
	out.id, out.revs, out.version = first(ids), joinSet(revs), joinSet(vers)

	return out, nil
}

func first(ss []string) string {
	if len(ss) == 0 {
		return ""
	}
	slices.Sort(ss)

	return ss[0]
}

// joinSet sorts, de-duplicates and comma-joins.
func joinSet(ss []string) string {
	slices.Sort(ss)

	return strings.Join(slices.Compact(ss), ",")
}

// imageTag returns the tag of an image reference, blank if it has none.
func imageTag(img string) string {
	if i := strings.Index(img, "@"); i >= 0 {
		img = img[:i]
	}
	slash := strings.LastIndex(img, "/")
	colon := strings.LastIndex(img, ":")
	if colon <= slash {
		return ""
	}

	return img[colon+1:]
}

func regionsOf(ctx context.Context, f dao.Factory, dial dynamic.Interface) (string, error) {
	if ok, err := may(f, client.ClusterScope, client.NodeGVR, "", client.ListAccess); !ok {
		return "", err
	}
	var (
		regions []string
		cont    string
		failed  error
	)
	for range maxNodePages {
		ll, err := dial.Resource(client.NodeGVR.GVR()).List(ctx, metav1.ListOptions{Limit: nodePage, Continue: cont})
		if err != nil {
			failed = unanswered(err)
			break
		}
		for i := range ll.Items {
			if r := ll.Items[i].GetLabels()[regionLabel]; r != "" {
				regions = append(regions, r)
			}
		}
		if cont = ll.GetContinue(); cont == "" {
			break
		}
	}

	return joinSet(regions), failed
}

// Cache keeps identities for the life of a session. An entry is only good for
// the factory it was resolved with: a session that redials gets a new factory
// and so a new identity.
type Cache struct {
	mx sync.Mutex
	m  map[string]cached
	// ids are the cluster IDs looked up on their own, by ClusterID.
	ids map[string]*idLookup
}

type cached struct {
	f    dao.Factory
	root string
	id   Identity
	at   time.Time
}

// noIDFor is how long an identity without a cluster ID is kept. Nothing tells
// a cluster that has no istiod from one whose access check was answered wrong
// once, so the first is asked again now and then rather than the second never.
var noIDFor = time.Minute

func (e *cached) good(f dao.Factory, rootNS string) bool {
	if e.f != f || e.root != rootNS {
		return false
	}

	return e.id.ClusterID != "" || time.Since(e.at) < noIDFor
}

const (
	// idTimeout bounds a lookup of a cluster ID. It does not end with the
	// caller that started it: an answer that comes late is kept.
	idTimeout = 30 * time.Second
	// idRetryMin and idRetryMax bound the wait before a lookup that failed is
	// made again. It doubles with each failure.
	idRetryMin = 5 * time.Second
	idRetryMax = 5 * time.Minute
)

// idLookup is what is known of the cluster ID of a cluster, for one factory.
type idLookup struct {
	f    dao.Factory
	root string
	id   string
	// busy is closed when the lookup in flight ends, nil when none is.
	busy chan struct{}
	// fails counts the failed lookups in a row, err is the last one's error,
	// and retryAt is when the next one may go.
	fails   int
	err     error
	retryAt time.Time
}

// idRetry is the wait after fails failed lookups in a row.
func idRetry(fails int) time.Duration {
	d := idRetryMin
	for i := 1; i < fails && d < idRetryMax; i++ {
		d *= 2
	}

	return min(d, idRetryMax)
}

// ClusterID returns the Istio cluster ID of the cluster known as key: what was
// resolved of it with this factory, or what istiod tells, which is all that is
// read. There is one lookup in flight per cluster, whoever asks; the caller
// waits for it until ctx is done, and the lookup goes on without it. A lookup
// that failed is not made again until its backoff passed: the error is told
// meanwhile. A cluster ID that was found is kept.
func (c *Cache) ClusterID(ctx context.Context, key string, f dao.Factory, rootNS string) (string, error) {
	c.mx.Lock()
	if e, ok := c.m[key]; ok && e.f == f && e.root == rootNS && e.id.ClusterID != "" {
		c.mx.Unlock()
		return e.id.ClusterID, nil
	}
	if c.ids == nil {
		c.ids = make(map[string]*idLookup)
	}
	l, ok := c.ids[key]
	if !ok || l.f != f || l.root != rootNS {
		l = &idLookup{f: f, root: rootNS}
		c.ids[key] = l
	}
	switch {
	case l.id != "":
		c.mx.Unlock()
		return l.id, nil
	case l.busy == nil && time.Now().Before(l.retryAt):
		err := l.err
		c.mx.Unlock()
		return "", err
	case l.busy == nil:
		l.busy = make(chan struct{})
		// It is shared by whoever asks meanwhile: it does not end with the
		// caller that happened to start it.
		go c.lookup(context.WithoutCancel(ctx), l)
	}
	busy := l.busy
	c.mx.Unlock()

	select {
	case <-busy:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	c.mx.Lock()
	defer c.mx.Unlock()

	return l.id, l.err
}

// lookup resolves the cluster ID of l, and keeps what it found.
func (c *Cache) lookup(ctx context.Context, l *idLookup) {
	ctx, cancel := context.WithTimeout(ctx, idTimeout)
	defer cancel()

	id, err := ClusterID(ctx, l.f, l.root)

	c.mx.Lock()
	defer c.mx.Unlock()
	if err == nil {
		l.id, l.fails, l.err, l.retryAt = id, 0, nil, time.Time{}
	} else {
		l.fails++
		l.err, l.retryAt = err, time.Now().Add(idRetry(l.fails))
	}
	close(l.busy)
	l.busy = nil
}

// Identify returns the identity of the cluster known as key, resolving it once
// per factory. Only complete resolutions are kept: one cut short, or that a
// source failed to answer, is not, and the next call asks again.
func (c *Cache) Identify(ctx context.Context, key string, f dao.Factory, rootNS string) (Identity, error) {
	c.mx.Lock()
	if e, ok := c.m[key]; ok && e.good(f, rootNS) {
		c.mx.Unlock()
		return e.id, nil
	}
	c.mx.Unlock()

	id, err := Identify(ctx, f, rootNS)
	if err != nil {
		return id, err
	}
	c.mx.Lock()
	defer c.mx.Unlock()
	if c.m == nil {
		c.m = make(map[string]cached)
	}
	c.m[key] = cached{f: f, root: rootNS, id: id, at: time.Now()}

	return id, nil
}

// Cached returns what is kept of the cluster known as key, whatever factory it
// was resolved with, without asking the cluster: for one that can't be reached.
// A cluster whose ID only was looked up has that only.
func (c *Cache) Cached(key string) (Identity, bool) {
	c.mx.Lock()
	defer c.mx.Unlock()

	e, ok := c.m[key]
	if l, has := c.ids[key]; has && l.id != "" && e.id.ClusterID == "" {
		e.id.ClusterID, ok = l.id, true
	}

	return e.id, ok
}

// Forget drops what is kept of a cluster.
func (c *Cache) Forget(key string) {
	c.mx.Lock()
	defer c.mx.Unlock()

	delete(c.m, key)
	delete(c.ids, key)
}

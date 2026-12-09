// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package fakecluster is an in-process fake of one or more Kubernetes API
// servers, backed by httptest. It serves just enough of the API (discovery,
// list, get, watch, table, access reviews and writes) for the real client,
// informer factories and DAOs to run against it.
//
// It is meant for tests only and must not be imported from production code.
package fakecluster

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kwatch "k8s.io/apimachinery/pkg/watch"
)

const (
	keyAPIVersion = "apiVersion"
	keyKind       = "kind"
	keyMetadata   = "metadata"
	verV1         = "v1"
	metaV1        = "meta.k8s.io/v1"
	keyRV         = "resourceVersion"
	strTrue       = "true"
)

// Options configures a fake cluster.
type Options struct {
	// Name identifies the cluster. It doubles as the kube context name.
	Name string
}

// Request is a request received by the fake api server.
type Request struct {
	Method   string
	Path     string
	RawQuery string
}

// Cluster is a fake Kubernetes API server.
type Cluster struct {
	t    testing.TB
	name string
	srv  *httptest.Server

	mx         sync.Mutex
	rv         int64
	uid        int64
	reachable  bool
	latency    time.Duration
	denied     map[string]struct{}
	forbidden  map[string]struct{}
	proxies    map[string]http.Handler
	podProxies map[string]http.Handler
	reqs       []Request

	// groups lists group versions in registration order, the first version
	// registered for a group being its preferred one.
	groups    []schema.GroupVersion
	resources map[schema.GroupVersion][]metav1.APIResource
	columns   map[schema.GroupVersionResource][]string
	store     map[schema.GroupVersionResource]map[string]*unstructured.Unstructured
	log       []event
	logs      map[string]*podLog
	logDrop   chan struct{}
	closed    chan struct{}
	closeOnce sync.Once
	watchers  map[*watcher]struct{}
}

type event struct {
	rv  int64
	typ kwatch.EventType
	gvr schema.GroupVersionResource
	obj *unstructured.Unstructured
}

// New starts a fake api server that is closed when the test completes.
func New(t testing.TB, opts Options) *Cluster {
	t.Helper()

	name := opts.Name
	if name == "" {
		name = "fake"
	}
	c := &Cluster{
		t:         t,
		name:      name,
		reachable: true,
		denied:    make(map[string]struct{}),
		forbidden: make(map[string]struct{}),
		resources: make(map[schema.GroupVersion][]metav1.APIResource),
		columns:   make(map[schema.GroupVersionResource][]string),
		store:     make(map[schema.GroupVersionResource]map[string]*unstructured.Unstructured),
		watchers:  make(map[*watcher]struct{}),
		logs:      make(map[string]*podLog),
		logDrop:   make(chan struct{}),
		closed:    make(chan struct{}),
	}
	c.addDefaults()
	c.srv = httptest.NewServer(http.HandlerFunc(c.serve))
	t.Cleanup(c.Close)

	return c
}

// Name returns the cluster name.
func (c *Cluster) Name() string { return c.name }

// URL returns the api server address.
func (c *Cluster) URL() string { return c.srv.URL }

// Close stops the server. It is called automatically at the end of the test.
func (c *Cluster) Close() {
	c.closeOnce.Do(func() { close(c.closed) })
	c.dropWatchers()
	c.srv.CloseClientConnections()
	c.srv.Close()
}

// SetReachable toggles the cluster. While unreachable, every request is
// answered with a 503 and open watches are terminated.
func (c *Cluster) SetReachable(ok bool) {
	c.mx.Lock()
	c.reachable = ok
	c.mx.Unlock()
	if !ok {
		c.dropWatchers()
	}
}

// SetLatency delays every response by d.
func (c *Cluster) SetLatency(d time.Duration) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.latency = d
}

// Deny makes access reviews for verb on resource answer "not allowed".
// Either may be "*".
func (c *Cluster) Deny(verb, resource string) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.denied[verb+"/"+resource] = struct{}{}
}

// Allow undoes a previous Deny.
func (c *Cluster) Allow(verb, resource string) {
	c.mx.Lock()
	defer c.mx.Unlock()

	delete(c.denied, verb+"/"+resource)
}

// Forbid makes reads of resource answer 403 Forbidden, as a cluster does to
// a user that is not allowed to list it. Unlike Deny, which only changes what
// access reviews say, requests are refused.
func (c *Cluster) Forbid(resource string) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.forbidden[resource] = struct{}{}
}

// Requests returns every request received so far, including refused ones.
func (c *Cluster) Requests() []Request {
	c.mx.Lock()
	defer c.mx.Unlock()

	return append([]Request(nil), c.reqs...)
}

// RequestCount returns how many requests had a path starting with prefix.
func (c *Cluster) RequestCount(prefix string) int {
	c.mx.Lock()
	defer c.mx.Unlock()

	var n int
	for _, r := range c.reqs {
		if len(r.Path) >= len(prefix) && r.Path[:len(prefix)] == prefix {
			n++
		}
	}

	return n
}

// SetColumns overrides the table columns served for a resource. "Name" and
// "Age" are filled in, any other column is left blank. The default is Name and
// Age.
func (c *Cluster) SetColumns(gvr schema.GroupVersionResource, cols ...string) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.columns[gvr] = cols
}

// AddResource extends discovery with a resource served under gv. The first
// version registered for a group is the group's preferred version.
func (c *Cluster) AddResource(res metav1.APIResource, gv schema.GroupVersion) { //nolint:gocritic // value keeps call sites readable.
	c.mx.Lock()
	defer c.mx.Unlock()

	c.addResourceLocked(&res, gv)
}

func (c *Cluster) addResourceLocked(res *metav1.APIResource, gv schema.GroupVersion) {
	if len(res.Verbs) == 0 {
		res.Verbs = allVerbs
	}
	if res.SingularName == "" {
		res.SingularName = lower(res.Kind)
	}
	if _, ok := c.resources[gv]; !ok {
		c.groups = append(c.groups, gv)
	}
	c.resources[gv] = append(c.resources[gv], *res)
}

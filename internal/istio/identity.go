// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio

import (
	"context"
	"slices"
	"strings"
	"sync"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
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
// there or not readable blanks its fields and nothing else. The call returns
// when ctx is done with what was resolved by then, and ctx's error.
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
	run(func() part {
		net := networkOf(ctx, f, dial, rootNS)
		return func(i *Identity) { i.Network = net }
	})
	run(func() part {
		istiod := istiodOf(ctx, f, dial, rootNS)
		return func(i *Identity) { i.ClusterID, i.Revisions, i.Version = istiod.id, istiod.revs, istiod.version }
	})
	run(func() part {
		regions := regionsOf(ctx, f, dial)
		return func(i *Identity) { i.Regions = regions }
	})
	for range 3 {
		select {
		case p := <-parts:
			p(&id)
		case <-ctx.Done():
			return id, ctx.Err()
		}
	}

	return id, nil
}

func allowed(f dao.Factory, ns string, gvr *client.GVR, verbs []string) bool {
	ok, err := f.Client().CanI(ns, gvr, "", verbs)

	return err == nil && ok
}

func networkOf(ctx context.Context, f dao.Factory, dial dynamic.Interface, rootNS string) string {
	if ok, err := f.Client().CanI(client.ClusterScope, client.NsGVR, rootNS, client.GetAccess); err != nil || !ok {
		return ""
	}
	o, err := dial.Resource(client.NsGVR.GVR()).Get(ctx, rootNS, metav1.GetOptions{})
	if err != nil {
		return ""
	}

	return o.GetLabels()[networkLabel]
}

type istiodInfo struct{ id, revs, version string }

func istiodOf(ctx context.Context, f dao.Factory, dial dynamic.Interface, rootNS string) istiodInfo {
	var out istiodInfo
	if !allowed(f, rootNS, client.DpGVR, client.ListAccess) {
		return out
	}
	ll, err := dial.Resource(deployGVR).Namespace(rootNS).List(ctx, metav1.ListOptions{LabelSelector: istiodSelector})
	if err != nil {
		return out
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

	return out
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

func regionsOf(ctx context.Context, f dao.Factory, dial dynamic.Interface) string {
	if !allowed(f, client.ClusterScope, client.NodeGVR, client.ListAccess) {
		return ""
	}
	var (
		regions []string
		cont    string
	)
	for range maxNodePages {
		ll, err := dial.Resource(client.NodeGVR.GVR()).List(ctx, metav1.ListOptions{Limit: nodePage, Continue: cont})
		if err != nil {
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

	return joinSet(regions)
}

// Cache keeps identities for the life of a session. An entry is only good for
// the factory it was resolved with: a session that redials gets a new factory
// and so a new identity.
type Cache struct {
	mx sync.Mutex
	m  map[string]cached
}

type cached struct {
	f    dao.Factory
	root string
	id   Identity
}

// Identify returns the identity of the cluster known as key, resolving it once
// per factory. Only complete resolutions are kept: one cut short is not.
func (c *Cache) Identify(ctx context.Context, key string, f dao.Factory, rootNS string) (Identity, error) {
	c.mx.Lock()
	if e, ok := c.m[key]; ok && e.f == f && e.root == rootNS {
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
	c.m[key] = cached{f: f, root: rootNS, id: id}

	return id, nil
}

// Cached returns what is kept of the cluster known as key, whatever factory it
// was resolved with, without asking the cluster: for one that can't be reached.
func (c *Cache) Cached(key string) (Identity, bool) {
	c.mx.Lock()
	defer c.mx.Unlock()

	e, ok := c.m[key]

	return e.id, ok
}

// Forget drops what is kept of a cluster.
func (c *Cache) Forget(key string) {
	c.mx.Lock()
	defer c.mx.Unlock()

	delete(c.m, key)
}

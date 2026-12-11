// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"

	apiext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	kwatch "k8s.io/apimachinery/pkg/watch"
)

var allVerbs = metav1.Verbs{"create", "delete", "get", "list", "patch", "update", "watch"}

func lower(s string) string { return strings.ToLower(s) }

func (c *Cluster) addDefaults() {
	core := schema.GroupVersion{Version: verV1}
	apps := schema.GroupVersion{Group: "apps", Version: verV1}
	ext := schema.GroupVersion{Group: "apiextensions.k8s.io", Version: verV1}
	authz := schema.GroupVersion{Group: "authorization.k8s.io", Version: verV1}

	res := func(name, kind string, namespaced bool, short ...string) *metav1.APIResource {
		return &metav1.APIResource{Name: name, Kind: kind, Namespaced: namespaced, ShortNames: short}
	}
	for _, r := range []*metav1.APIResource{
		res("namespaces", "Namespace", false, "ns"),
		res("pods", "Pod", true, "po"),
		res("nodes", "Node", false, "no"),
		res("services", "Service", true, "svc"),
		res("configmaps", "ConfigMap", true, "cm"),
		res("secrets", "Secret", true),
	} {
		c.addResourceLocked(r, core)
	}
	for _, r := range []*metav1.APIResource{
		res("deployments", "Deployment", true, "deploy"),
		res("daemonsets", "DaemonSet", true, "ds"),
		res("statefulsets", "StatefulSet", true, "sts"),
		res("replicasets", "ReplicaSet", true, "rs"),
	} {
		c.addResourceLocked(r, apps)
	}
	c.addResourceLocked(res("customresourcedefinitions", "CustomResourceDefinition", false, "crd", "crds"), ext)
	sar := res("selfsubjectaccessreviews", "SelfSubjectAccessReview", false)
	sar.Verbs = metav1.Verbs{"create"}
	c.addResourceLocked(sar, authz)
}

// AddCRD registers a custom resource in discovery and adds the matching
// CustomResourceDefinition object, as a real cluster would have.
func (c *Cluster) AddCRD(group, version, plural, kind string, namespaced bool) {
	c.t.Helper()

	c.AddResource(metav1.APIResource{Name: plural, Kind: kind, Namespaced: namespaced}, schema.GroupVersion{Group: group, Version: version})
	scope := apiext.ClusterScoped
	if namespaced {
		scope = apiext.NamespaceScoped
	}
	crd := &apiext.CustomResourceDefinition{
		TypeMeta:   metav1.TypeMeta{APIVersion: "apiextensions.k8s.io/v1", Kind: "CustomResourceDefinition"},
		ObjectMeta: metav1.ObjectMeta{Name: plural + "." + group},
		Spec: apiext.CustomResourceDefinitionSpec{
			Group: group,
			Scope: scope,
			Names: apiext.CustomResourceDefinitionNames{
				Plural: plural, Singular: lower(kind), Kind: kind, ListKind: kind + "List",
			},
			Versions: []apiext.CustomResourceDefinitionVersion{{Name: version, Served: true, Storage: true}},
		},
	}
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(crd)
	if err != nil {
		c.t.Fatalf("fakecluster: unable to convert CRD: %v", err)
	}
	c.Add(&unstructured.Unstructured{Object: m})
}

// NewObject returns a minimal object of the given kind. Leave ns empty for
// cluster scoped objects.
func NewObject(apiVersion, kind, ns, name string) *unstructured.Unstructured {
	o := &unstructured.Unstructured{Object: map[string]any{}}
	o.SetAPIVersion(apiVersion)
	o.SetKind(kind)
	o.SetNamespace(ns)
	o.SetName(name)

	return o
}

// Pod returns a minimal pod.
func Pod(ns, name string) *unstructured.Unstructured {
	return NewObject(verV1, "Pod", ns, name)
}

func key(ns, name string) string { return ns + "/" + name }

// gvrFor resolves an object's group version and kind to its resource.
func (c *Cluster) gvrFor(obj *unstructured.Unstructured) (schema.GroupVersionResource, bool) {
	gv, err := schema.ParseGroupVersion(obj.GetAPIVersion())
	if err != nil {
		return schema.GroupVersionResource{}, false
	}
	for i := range c.resources[gv] {
		if r := &c.resources[gv][i]; r.Kind == obj.GetKind() {
			return gv.WithResource(r.Name), true
		}
	}

	return schema.GroupVersionResource{}, false
}

// Add seeds objects, replacing any object with the same identity. Watchers
// get ADDED or MODIFIED events.
func (c *Cluster) Add(objs ...*unstructured.Unstructured) {
	c.t.Helper()

	c.mx.Lock()
	defer c.mx.Unlock()
	for _, o := range objs {
		gvr, ok := c.gvrFor(o)
		if !ok {
			c.t.Fatalf("fakecluster %s: %s %s is not served, use AddResource first", c.name, o.GetAPIVersion(), o.GetKind())
		}
		c.upsertLocked(gvr, o.DeepCopy())
	}
}

// Update replaces an existing object. Watchers get a MODIFIED event.
func (c *Cluster) Update(obj *unstructured.Unstructured) {
	c.t.Helper()

	c.mx.Lock()
	defer c.mx.Unlock()
	gvr, ok := c.gvrFor(obj)
	if !ok {
		c.t.Fatalf("fakecluster %s: %s %s is not served", c.name, obj.GetAPIVersion(), obj.GetKind())
	}
	if _, ok := c.store[gvr][key(obj.GetNamespace(), obj.GetName())]; !ok {
		c.t.Fatalf("fakecluster %s: cannot update missing %s %s/%s", c.name, gvr.Resource, obj.GetNamespace(), obj.GetName())
	}
	c.upsertLocked(gvr, obj.DeepCopy())
}

// Delete removes an object. Watchers get a DELETED event. Deleting a missing
// object is a no-op.
func (c *Cluster) Delete(gvr schema.GroupVersionResource, ns, name string) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.deleteLocked(gvr, ns, name)
}

// Get returns a copy of an object.
func (c *Cluster) Get(gvr schema.GroupVersionResource, ns, name string) (*unstructured.Unstructured, bool) {
	c.mx.Lock()
	defer c.mx.Unlock()

	o, ok := c.store[gvr][key(ns, name)]
	if !ok {
		return nil, false
	}

	return o.DeepCopy(), true
}

// List returns copies of the objects of a resource in a namespace, or in all
// namespaces if ns is empty.
func (c *Cluster) List(gvr schema.GroupVersionResource, ns string) []*unstructured.Unstructured {
	c.mx.Lock()
	defer c.mx.Unlock()

	return c.listLocked(gvr, ns)
}

func (c *Cluster) listLocked(gvr schema.GroupVersionResource, ns string) []*unstructured.Unstructured {
	var oo []*unstructured.Unstructured
	for _, o := range c.store[gvr] {
		if ns == "" || o.GetNamespace() == ns {
			oo = append(oo, o.DeepCopy())
		}
	}
	sort.Slice(oo, func(i, j int) bool {
		return key(oo[i].GetNamespace(), oo[i].GetName()) < key(oo[j].GetNamespace(), oo[j].GetName())
	})

	return oo
}

func (c *Cluster) upsertLocked(gvr schema.GroupVersionResource, o *unstructured.Unstructured) {
	k := key(o.GetNamespace(), o.GetName())
	if c.store[gvr] == nil {
		c.store[gvr] = make(map[string]*unstructured.Unstructured)
	}
	typ := kwatch.Modified
	prev, ok := c.store[gvr][k]
	if !ok {
		typ = kwatch.Added
		c.uid++
	}
	if o.GetUID() == "" {
		if ok {
			o.SetUID(prev.GetUID())
		} else {
			o.SetUID(types.UID(fmt.Sprintf("00000000-0000-0000-0000-%012d", c.uid)))
		}
	}
	if ts := o.GetCreationTimestamp(); ts.IsZero() {
		if ok {
			o.SetCreationTimestamp(prev.GetCreationTimestamp())
		} else {
			// Old enough for its age to keep its width for a long while:
			// 30m reads as 30m to 99m, where a minute old object reads 60s,
			// then 100s, then 2m0s, and moves the columns of a screen as
			// the seconds go by.
			o.SetCreationTimestamp(metav1.NewTime(time.Now().Add(-createdAgo)))
		}
	}
	c.rv++
	o.SetResourceVersion(strconv.FormatInt(c.rv, 10))
	c.store[gvr][k] = o
	c.emitLocked(typ, gvr, o)
}

// createdAgo is how long before it was added an object that tells no creation
// time was created.
const createdAgo = 30 * time.Minute

func (c *Cluster) deleteLocked(gvr schema.GroupVersionResource, ns, name string) {
	k := key(ns, name)
	o, ok := c.store[gvr][k]
	if !ok {
		return
	}
	delete(c.store[gvr], k)
	c.rv++
	o = o.DeepCopy()
	o.SetResourceVersion(strconv.FormatInt(c.rv, 10))
	c.emitLocked(kwatch.Deleted, gvr, o)
}

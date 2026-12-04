// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apiext "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery/cached/disk"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/rest"
)

// fakeCluster describes the API surface exposed by a fake api server.
type fakeCluster struct {
	hpaVersion string
	crds       []apiext.CustomResourceDefinition
}

type fakeConn struct {
	client.Connection
	disco *disk.CachedDiscoveryClient
}

func (*fakeConn) ConnectionOK() bool    { return true }
func (*fakeConn) ActiveContext() string { return "fake" }
func (c *fakeConn) CachedDiscovery() (*disk.CachedDiscoveryClient, error) {
	return c.disco, nil
}

type fakeFactory struct {
	conn *fakeConn
	crds []runtime.Object
}

var _ Factory = (*fakeFactory)(nil)

func (f *fakeFactory) Client() client.Connection { return f.conn }
func (*fakeFactory) Get(*client.GVR, string, bool, labels.Selector) (runtime.Object, error) {
	return nil, nil
}
func (f *fakeFactory) List(gvr *client.GVR, _ string, _ bool, _ labels.Selector) ([]runtime.Object, error) {
	if gvr == client.CrdGVR {
		return f.crds, nil
	}
	return nil, nil
}
func (*fakeFactory) ForResource(string, *client.GVR) (informers.GenericInformer, error) {
	return nil, nil
}
func (*fakeFactory) CanForResource(string, *client.GVR, []string) (informers.GenericInformer, error) {
	return nil, nil
}
func (*fakeFactory) WaitForCacheSync()            {}
func (*fakeFactory) DeleteForwarder(string) error { return nil }
func (*fakeFactory) Forwarders() watch.Forwarders { return nil }

func newFakeFactory(t *testing.T, fc fakeCluster) *fakeFactory {
	t.Helper()

	groups := []metav1.APIGroup{{
		Name:             "autoscaling",
		Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: "autoscaling/" + fc.hpaVersion, Version: fc.hpaVersion}},
		PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: "autoscaling/" + fc.hpaVersion, Version: fc.hpaVersion},
	}}
	lists := map[string]metav1.APIResourceList{
		"/api/v1": {
			GroupVersion: "v1",
			APIResources: []metav1.APIResource{{Name: "pods", Kind: "Pod", Namespaced: true, Verbs: []string{"get", "list"}}},
		},
		"/apis/autoscaling/" + fc.hpaVersion: {
			GroupVersion: "autoscaling/" + fc.hpaVersion,
			APIResources: []metav1.APIResource{{Name: "horizontalpodautoscalers", Kind: "HorizontalPodAutoscaler", Namespaced: true, Verbs: []string{"get", "list"}}},
		},
	}
	crdObjs := make([]runtime.Object, 0, len(fc.crds))
	for i := range fc.crds {
		crd := &fc.crds[i]
		gv := crd.Spec.Group + "/" + crd.Spec.Versions[0].Name
		groups = append(groups, metav1.APIGroup{
			Name:             crd.Spec.Group,
			Versions:         []metav1.GroupVersionForDiscovery{{GroupVersion: gv, Version: crd.Spec.Versions[0].Name}},
			PreferredVersion: metav1.GroupVersionForDiscovery{GroupVersion: gv, Version: crd.Spec.Versions[0].Name},
		})
		lists["/apis/"+gv] = metav1.APIResourceList{
			GroupVersion: gv,
			APIResources: []metav1.APIResource{{Name: crd.Spec.Names.Plural, Kind: crd.Spec.Names.Kind, Namespaced: true}},
		}
		m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(crd)
		require.NoError(t, err)
		crdObjs = append(crdObjs, &unstructured.Unstructured{Object: m})
	}

	mux := http.NewServeMux()
	serve := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(v))
	}
	mux.HandleFunc("/api", func(w http.ResponseWriter, _ *http.Request) {
		serve(w, metav1.APIVersions{TypeMeta: metav1.TypeMeta{Kind: "APIVersions"}, Versions: []string{"v1"}})
	})
	mux.HandleFunc("/apis", func(w http.ResponseWriter, _ *http.Request) {
		serve(w, metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList"}, Groups: groups})
	})
	for p, l := range lists {
		l.TypeMeta = metav1.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"}
		mux.HandleFunc(p, func(w http.ResponseWriter, _ *http.Request) { serve(w, l) })
	}
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	dc, err := disk.NewCachedDiscoveryClientForConfig(&rest.Config{Host: srv.URL}, t.TempDir(), t.TempDir(), 0)
	require.NoError(t, err)

	return &fakeFactory{conn: &fakeConn{disco: dc}, crds: crdObjs}
}

func widgetCRD() apiext.CustomResourceDefinition {
	return apiext.CustomResourceDefinition{
		Spec: apiext.CustomResourceDefinitionSpec{
			Group: "example.com",
			Names: apiext.CustomResourceDefinitionNames{Kind: "Widget", Plural: "widgets"},
			Versions: []apiext.CustomResourceDefinitionVersion{
				{Name: "v1", Served: true, Storage: true},
			},
		},
	}
}

func TestMetaForIsolatesFactories(t *testing.T) {
	a := newFakeFactory(t, fakeCluster{hpaVersion: "v2", crds: []apiext.CustomResourceDefinition{widgetCRD()}})
	b := newFakeFactory(t, fakeCluster{hpaVersion: "v2beta2"})
	t.Cleanup(func() { ReleaseMeta(a); ReleaseMeta(b) })

	hpaV2 := client.NewGVR("autoscaling/v2/horizontalpodautoscalers")
	hpaBeta := client.NewGVR("autoscaling/v2beta2/horizontalpodautoscalers")
	widgets := client.NewGVR("example.com/v1/widgets")

	ma, mb := MetaFor(a), MetaFor(b)
	require.NotSame(t, ma, mb)
	assert.Same(t, ma, MetaFor(a))

	require.NoError(t, ma.LoadResources(a))
	require.NoError(t, mb.LoadResources(b))

	_, err := ma.MetaFor(hpaV2)
	require.NoError(t, err)
	_, err = ma.MetaFor(hpaBeta)
	require.Error(t, err)
	res, err := ma.MetaFor(widgets)
	require.NoError(t, err)
	assert.True(t, IsCRD(res))
	assert.Equal(t, widgets, ma.Lookup("widgets"))

	_, err = mb.MetaFor(hpaBeta)
	require.NoError(t, err)
	_, err = mb.MetaFor(hpaV2)
	require.Error(t, err)
	_, err = mb.MetaFor(widgets)
	require.Error(t, err)
	assert.Equal(t, client.NoGVR, mb.Lookup("widgets"))

	// Reloading one cluster must not touch the other.
	require.NoError(t, mb.LoadResources(b))
	_, err = ma.MetaFor(widgets)
	require.NoError(t, err)
	_, err = ma.MetaFor(hpaV2)
	require.NoError(t, err)

	// Static entries are available everywhere.
	_, err = mb.MetaFor(client.PfGVR)
	require.NoError(t, err)

	ReleaseMeta(a)
	assert.NotSame(t, ma, MetaFor(a))
	_, err = MetaFor(a).MetaFor(hpaV2)
	require.Error(t, err)
}

func TestMetaForNilFactory(t *testing.T) {
	var m *Meta
	require.NotPanics(t, func() { m = MetaFor(nil) })
	require.NotNil(t, m)

	for _, gvr := range []*client.GVR{client.PfGVR, client.RbacGVR, client.HmGVR, client.CtGVR} {
		_, err := m.MetaFor(gvr)
		require.NoError(t, err, gvr.String())
	}
	_, err := m.MetaFor(client.NewGVR("v1/pods"))
	require.Error(t, err)
	assert.Same(t, m, MetaFor(nil))
}

func TestMetaConcurrentAccess(t *testing.T) {
	a := newFakeFactory(t, fakeCluster{hpaVersion: "v2", crds: []apiext.CustomResourceDefinition{widgetCRD()}})
	b := newFakeFactory(t, fakeCluster{hpaVersion: "v2beta2"})
	t.Cleanup(func() { ReleaseMeta(a); ReleaseMeta(b) })

	var wg sync.WaitGroup
	for _, f := range []*fakeFactory{a, b} {
		for range 4 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 20 {
					m := MetaFor(f)
					assert.NoError(t, m.LoadResources(f))
					_ = m.Lookup("widgets")
					_ = m.AllGVRs()
					_, _, _ = m.GVK2GVR(schema.GroupVersion{Version: "v1"}, "Pod")
					_, _ = m.IsNamespaced(client.PfGVR)
					_, _ = m.MetaFor(client.PfGVR)
					m.RegisterMeta("v1/dummies", &metav1.APIResource{Name: "dummies"})
				}
			}()
		}
	}
	wg.Wait()
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package drift_test

import (
	"testing"

	"github.com/derailed/k9s/internal/drift"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

var order = []string{"use1", "euw1", "apse2"}

// wl builds a deployment with one container.
func wl(ns, name, image string, replicas, ready int64) *unstructured.Unstructured {
	o := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apps/v1",
		"kind":       "Deployment",
		"metadata": map[string]any{
			"namespace": ns, "name": name,
			"annotations": map[string]any{"deployment.kubernetes.io/revision": "7"},
		},
		"spec": map[string]any{
			"replicas": replicas,
			"template": map[string]any{
				"metadata": map[string]any{
					"creationTimestamp": nil,
					"labels":            map[string]any{"app": name},
				},
				"spec": map[string]any{
					"containers": []any{map[string]any{
						"name": "app", "image": image,
						"env": []any{map[string]any{"name": "LOG", "value": "info"}},
					}},
				},
			},
		},
		"status": map[string]any{"readyReplicas": ready},
	}}

	return o
}

func set(t *testing.T, o *unstructured.Unstructured, v any, path ...string) {
	t.Helper()
	require.NoError(t, unstructured.SetNestedField(o.Object, v, path...))
}

func same3(mk func() *unstructured.Unstructured) map[string][]*unstructured.Unstructured {
	return map[string][]*unstructured.Unstructured{
		"use1": {mk()}, "euw1": {mk()}, "apse2": {mk()},
	}
}

func web() *unstructured.Unstructured { return wl("shop", "web", "img:1", 3, 3) }

func TestComputeNoDrift(t *testing.T) {
	res := drift.Compute(order, same3(web), drift.Options{})

	require.Len(t, res.Rows, 1)
	r := res.Rows[0]
	assert.Equal(t, "Deployment", r.Kind)
	assert.Equal(t, "shop", r.Namespace)
	assert.Equal(t, "web", r.Name)
	assert.Equal(t, "3/3", r.ClustersText())
	assert.Equal(t, "same", r.ImagesText())
	assert.Equal(t, "3|3|3", r.ReplicasText())
	assert.Equal(t, "3|3|3", r.ReadyText())
	assert.Equal(t, "same", r.RevText())
	assert.Empty(t, r.DriftText())
	assert.False(t, r.Drifted())
	assert.Equal(t, 0, res.Drifted)
	assert.Equal(t, 1, res.Total)
}

func TestComputeEachClassAlone(t *testing.T) {
	uu := map[string]struct {
		mutate func(t *testing.T, objs map[string][]*unstructured.Unstructured)
		extra  []*unstructured.Unstructured // objects added to apse2
		want   string
		check  func(t *testing.T, r *drift.Row)
	}{
		"missing": {
			mutate: func(_ *testing.T, o map[string][]*unstructured.Unstructured) { o["apse2"] = nil },
			want:   "missing",
			check: func(t *testing.T, r *drift.Row) {
				assert.Equal(t, "2/3", r.ClustersText())
				assert.Equal(t, "3|3|-", r.ReplicasText())
				assert.Equal(t, "3|3|-", r.ReadyText())
				assert.Equal(t, "same", r.ImagesText())
			},
		},
		"image": {
			mutate: func(t *testing.T, o map[string][]*unstructured.Unstructured) {
				set(t, o["euw1"][0], []any{map[string]any{
					"name": "app", "image": "img:2",
					"env": []any{map[string]any{"name": "LOG", "value": "info"}},
				}}, "spec", "template", "spec", "containers")
			},
			want:  "image",
			check: func(t *testing.T, r *drift.Row) { assert.Equal(t, "2 variants", r.ImagesText()) },
		},
		"replicas": {
			mutate: func(t *testing.T, o map[string][]*unstructured.Unstructured) {
				set(t, o["apse2"][0], int64(5), "spec", "replicas")
				set(t, o["apse2"][0], int64(4), "status", "readyReplicas")
			},
			want: "replicas",
			check: func(t *testing.T, r *drift.Row) {
				assert.Equal(t, "3|3|5", r.ReplicasText())
				assert.Equal(t, "3|3|4", r.ReadyText())
			},
		},
		"rev-template": {
			mutate: func(t *testing.T, o map[string][]*unstructured.Unstructured) {
				set(t, o["use1"][0], map[string]any{"app": "web", "istio.io/rev": "1-22"}, "spec", "template", "metadata", "labels")
			},
			want:  "rev",
			check: func(t *testing.T, r *drift.Row) { assert.Equal(t, "2 variants", r.RevText()) },
		},
		"rev-namespace": {
			extra: []*unstructured.Unstructured{ns("shop", map[string]string{"istio.io/rev": "canary"})},
			want:  "rev",
		},
		"rev-injection": {
			extra: []*unstructured.Unstructured{ns("shop", map[string]string{"istio-injection": "enabled"})},
			mutate: func(t *testing.T, o map[string][]*unstructured.Unstructured) {
				set(t, o["use1"][0], map[string]any{"app": "web", "istio.io/rev": "default"}, "spec", "template", "metadata", "labels")
				set(t, o["euw1"][0], map[string]any{"app": "web", "istio.io/rev": "default"}, "spec", "template", "metadata", "labels")
			},
			want: "", // the default revision, from the namespace label or the pod template, is the same
		},
		"spec": {
			mutate: func(t *testing.T, o map[string][]*unstructured.Unstructured) {
				set(t, o["euw1"][0], "node-pool-b", "spec", "template", "spec", "nodeSelector", "pool")
			},
			want: "spec",
		},
		"spec-env": {
			mutate: func(t *testing.T, o map[string][]*unstructured.Unstructured) {
				set(t, o["euw1"][0], []any{map[string]any{
					"name": "app", "image": "img:1",
					"env": []any{map[string]any{"name": "LOG", "value": "debug"}},
				}}, "spec", "template", "spec", "containers")
			},
			want: "spec",
		},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			objs := same3(web)
			if u.mutate != nil {
				u.mutate(t, objs)
			}
			// The namespace label feeds one cluster only.
			objs["apse2"] = append(objs["apse2"], u.extra...)
			res := drift.Compute(order, objs, drift.Options{})

			require.Len(t, res.Rows, 1)
			assert.Equal(t, u.want, res.Rows[0].DriftText())
			if u.check != nil {
				u.check(t, &res.Rows[0])
			}
		})
	}
}

func ns(name string, lbl map[string]string) *unstructured.Unstructured {
	o := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{"name": name},
	}}
	o.SetLabels(lbl)

	return o
}

func TestComputeCombined(t *testing.T) {
	objs := same3(web)
	objs["apse2"] = nil
	set(t, objs["euw1"][0], int64(5), "spec", "replicas")
	set(t, objs["euw1"][0], []any{map[string]any{
		"name": "app", "image": "img:2",
		"env": []any{map[string]any{"name": "LOG", "value": "debug"}},
	}}, "spec", "template", "spec", "containers")
	set(t, objs["euw1"][0], map[string]any{"app": "web", "istio.io/rev": "canary"}, "spec", "template", "metadata", "labels")

	res := drift.Compute(order, objs, drift.Options{})

	require.Len(t, res.Rows, 1)
	assert.Equal(t, "missing,image,replicas,rev,spec", res.Rows[0].DriftText())
}

func TestComputeHPASuppressesReplicas(t *testing.T) {
	objs := same3(web)
	set(t, objs["apse2"][0], int64(9), "spec", "replicas")
	hpa := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "autoscaling/v2", "kind": "HorizontalPodAutoscaler",
		"metadata": map[string]any{"namespace": "shop", "name": "web"},
		"spec":     map[string]any{"scaleTargetRef": map[string]any{"kind": "Deployment", "name": "web"}},
	}}
	// The autoscaler is in one cluster only: that is enough.
	objs["euw1"] = append(objs["euw1"], hpa)
	// An autoscaler in another namespace, or on another workload, changes nothing.
	other := hpa.DeepCopy()
	other.SetNamespace("elsewhere")

	res := drift.Compute(order, objs, drift.Options{})
	require.Len(t, res.Rows, 1)
	assert.Empty(t, res.Rows[0].DriftText())
	assert.Equal(t, "~3|3|9", res.Rows[0].ReplicasText())

	objs = same3(web)
	set(t, objs["apse2"][0], int64(9), "spec", "replicas")
	objs["euw1"] = append(objs["euw1"], other)
	res = drift.Compute(order, objs, drift.Options{})
	assert.Equal(t, "replicas", res.Rows[0].DriftText())
	assert.Equal(t, "3|3|9", res.Rows[0].ReplicasText())
}

func TestComputeKindsAndDaemonSets(t *testing.T) {
	mk := func(kind string, desired, ready int64) *unstructured.Unstructured {
		o := wl("shop", "agent", "img:1", 0, 0)
		o.SetKind(kind)
		if kind == "DaemonSet" {
			delete(o.Object["spec"].(map[string]any), "replicas")
			o.Object["status"] = map[string]any{"desiredNumberScheduled": desired, "numberReady": ready}
		}

		return o
	}
	objs := map[string][]*unstructured.Unstructured{
		"use1":  {mk("DaemonSet", 12, 12), mk("StatefulSet", 1, 1)},
		"euw1":  {mk("DaemonSet", 30, 29), mk("StatefulSet", 1, 1)},
		"apse2": {mk("DaemonSet", 7, 7), mk("StatefulSet", 1, 1)},
	}

	res := drift.Compute(order, objs, drift.Options{})
	require.Len(t, res.Rows, 2)
	for _, r := range res.Rows {
		assert.Empty(t, r.DriftText(), "%s: a daemon set follows its nodes", r.Kind)
	}
	assert.Equal(t, "12|30|7", res.Rows[0].ReplicasText())
	assert.Equal(t, "12|29|7", res.Rows[0].ReadyText())

	res = drift.Compute(order, objs, drift.Options{Kinds: []string{drift.KindStatefulSet}})
	require.Len(t, res.Rows, 1)
	assert.Equal(t, "StatefulSet", res.Rows[0].Kind)
}

func TestComputeOrdering(t *testing.T) {
	objs := map[string][]*unstructured.Unstructured{"use1": nil, "euw1": nil, "apse2": nil}
	for _, c := range order {
		for _, n := range []string{"a-ok", "b-ok", "z-drift", "m-drift"} {
			img := "img:1"
			if c == "euw1" && (n == "z-drift" || n == "m-drift") {
				img = "img:2"
			}
			objs[c] = append(objs[c], wl("shop", n, img, 1, 1))
		}
		objs[c] = append(objs[c], wl("aaa", "first-ns", "img:1", 1, 1))
	}

	res := drift.Compute(order, objs, drift.Options{})

	var names []string
	for _, r := range res.Rows {
		names = append(names, r.Namespace+"/"+r.Name)
	}
	assert.Equal(t, []string{"shop/m-drift", "shop/z-drift", "aaa/first-ns", "shop/a-ok", "shop/b-ok"}, names)
	assert.Equal(t, 2, res.Drifted)
	assert.Equal(t, 5, res.Total)
}

func TestComputeDoesNotModifyInput(t *testing.T) {
	objs := same3(web)
	set(t, objs["use1"][0], map[string]any{"kubectl.kubernetes.io/restartedAt": "now"}, "spec", "template", "metadata", "annotations")
	before := objs["use1"][0].DeepCopy()

	_ = drift.Compute(order, objs, drift.Options{})
	_ = drift.Diff(order, nil, map[string]*unstructured.Unstructured{"use1": objs["use1"][0], "euw1": objs["euw1"][0]})

	assert.Equal(t, before, objs["use1"][0])
}

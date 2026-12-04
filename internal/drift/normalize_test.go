// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package drift_test

import (
	"strings"
	"testing"

	"github.com/derailed/k9s/internal/drift"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func nodeAffinity() map[string]any {
	return map[string]any{"nodeAffinity": map[string]any{
		"requiredDuringSchedulingIgnoredDuringExecution": map[string]any{"nodeSelectorTerms": []any{
			map[string]any{"matchExpressions": []any{
				map[string]any{"key": "topology.kubernetes.io/zone", "operator": "In", "values": []any{"use1-a"}},
				map[string]any{"key": "topology.istio.io/network", "operator": "In", "values": []any{"n1"}},
			}},
		}},
		"preferredDuringSchedulingIgnoredDuringExecution": []any{
			map[string]any{"weight": int64(10), "preference": map[string]any{"matchExpressions": []any{
				map[string]any{"key": "topology.kubernetes.io/region", "operator": "In", "values": []any{"us-east-1"}},
			}}},
		},
	}}
}

// TestNormalization checks, one rule at a time, that a difference only in what
// is ignored is no drift, and that the same difference elsewhere is.
func TestNormalization(t *testing.T) {
	uu := map[string]struct {
		path    []string
		a, b    any
		ignored bool
	}{
		"template-metadata-other": {path: []string{"spec", "template", "metadata", "generateName"}, a: "x", b: "y", ignored: true},
		"template-label":          {path: []string{"spec", "template", "metadata", "labels", "version"}, a: "v1", b: "v2"},
		"template-annotation":     {path: []string{"spec", "template", "metadata", "annotations", "prometheus.io/port"}, a: "1", b: "2"},
		"restartedAt":             {path: []string{"spec", "template", "metadata", "annotations", "kubectl.kubernetes.io/restartedAt"}, a: "t1", b: "t2", ignored: true},
		"template-revision-ann":   {path: []string{"spec", "template", "metadata", "annotations", "deployment.kubernetes.io/revision"}, a: "1", b: "9", ignored: true},
		"workload-metadata":       {path: []string{"metadata", "annotations", "deployment.kubernetes.io/revision"}, a: "1", b: "9", ignored: true},
		"workload-labels":         {path: []string{"metadata", "labels", "team"}, a: "a", b: "b", ignored: true}, // outside the pod template
		"selector-zone":           {path: []string{"spec", "template", "spec", "nodeSelector", "topology.kubernetes.io/zone"}, a: "a", b: "b", ignored: true},
		"selector-istio":          {path: []string{"spec", "template", "spec", "nodeSelector", "topology.istio.io/network"}, a: "a", b: "b", ignored: true},
		"selector-other":          {path: []string{"spec", "template", "spec", "nodeSelector", "pool"}, a: "a", b: "b"},
		"priority":                {path: []string{"spec", "template", "spec", "priorityClassName"}, a: "low", b: "high"},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			a, b := web(), web()
			require.NoError(t, unstructured.SetNestedField(a.Object, u.a, u.path...))
			require.NoError(t, unstructured.SetNestedField(b.Object, u.b, u.path...))

			if u.ignored {
				assert.Equal(t, drift.SpecHash(a), drift.SpecHash(b))
				assert.Equal(t, drift.TemplateYAML(a), drift.TemplateYAML(b))
			} else {
				assert.NotEqual(t, drift.SpecHash(a), drift.SpecHash(b))
				assert.NotEqual(t, drift.TemplateYAML(a), drift.TemplateYAML(b))
			}
		})
	}
}

func TestNormalizationEnv(t *testing.T) {
	withEnv := func(env ...any) *unstructured.Unstructured {
		o := web()
		require.NoError(t, unstructured.SetNestedField(o.Object, []any{map[string]any{
			"name": "app", "image": "img:1", "env": env,
		}}, "spec", "template", "spec", "containers"))
		require.NoError(t, unstructured.SetNestedField(o.Object, []any{map[string]any{
			"name": "init", "image": "init:1", "env": env,
		}}, "spec", "template", "spec", "initContainers"))

		return o
	}
	ev := func(n, v string) any { return map[string]any{"name": n, "value": v} }
	base := withEnv(ev("LOG", "info"))

	for _, n := range []string{"CLUSTER", "CLUSTER_ID", "REGION", "ISTIO_META_CLUSTER_ID"} {
		t.Run(n, func(t *testing.T) {
			a, b := withEnv(ev("LOG", "info"), ev(n, "use1")), withEnv(ev("LOG", "info"), ev(n, "euw1"))
			assert.Equal(t, drift.SpecHash(a), drift.SpecHash(b))
			assert.Equal(t, drift.SpecHash(base), drift.SpecHash(a), "present or not")
			assert.Equal(t, drift.TemplateYAML(base), drift.TemplateYAML(a))
		})
	}
	t.Run("others-count", func(t *testing.T) {
		assert.NotEqual(t, drift.SpecHash(base), drift.SpecHash(withEnv(ev("LOG", "info"), ev("CLUSTER_NAME", "x"))))
		assert.NotEqual(t, drift.SpecHash(withEnv(ev("REGIONS", "a"))), drift.SpecHash(withEnv(ev("REGIONS", "b"))))
	})
}

func TestNormalizationAffinity(t *testing.T) {
	withAff := func(aff map[string]any) *unstructured.Unstructured {
		o := web()
		require.NoError(t, unstructured.SetNestedMap(o.Object, aff, "spec", "template", "spec", "affinity"))

		return o
	}
	plain := web()

	t.Run("topology-keys-are-ignored", func(t *testing.T) {
		a := withAff(nodeAffinity())
		assert.Equal(t, drift.SpecHash(plain), drift.SpecHash(a), "all that is left of it is pruned")
		assert.NotContains(t, drift.TemplateYAML(a), "affinity")

		other := nodeAffinity()
		req := other["nodeAffinity"].(map[string]any)["requiredDuringSchedulingIgnoredDuringExecution"].(map[string]any)
		req["nodeSelectorTerms"].([]any)[0].(map[string]any)["matchExpressions"].([]any)[0].(map[string]any)["values"] = []any{"euw1-b"}
		assert.Equal(t, drift.SpecHash(a), drift.SpecHash(withAff(other)))
	})

	t.Run("other-keys-count", func(t *testing.T) {
		aff := nodeAffinity()
		req := aff["nodeAffinity"].(map[string]any)["requiredDuringSchedulingIgnoredDuringExecution"].(map[string]any)
		terms := req["nodeSelectorTerms"].([]any)[0].(map[string]any)
		terms["matchExpressions"] = append(terms["matchExpressions"].([]any),
			map[string]any{"key": "node.kubernetes.io/instance-type", "operator": "In", "values": []any{"m5.large"}})
		a := withAff(aff)

		assert.NotEqual(t, drift.SpecHash(plain), drift.SpecHash(a))
		y := drift.TemplateYAML(a)
		assert.Contains(t, y, "instance-type")
		assert.NotContains(t, y, "topology.")
	})

	t.Run("pod-anti-affinity-is-kept", func(t *testing.T) {
		a := withAff(map[string]any{"podAntiAffinity": map[string]any{
			"requiredDuringSchedulingIgnoredDuringExecution": []any{map[string]any{"topologyKey": "topology.kubernetes.io/zone"}},
		}})
		assert.NotEqual(t, drift.SpecHash(plain), drift.SpecHash(a))
		assert.Contains(t, drift.TemplateYAML(a), "topology.kubernetes.io/zone")
	})
}

func TestSpecHashLeavesImagesAndRevToTheirOwnClass(t *testing.T) {
	a, b := web(), web()
	require.NoError(t, unstructured.SetNestedField(b.Object, []any{map[string]any{
		"name": "app", "image": "img:2",
		"env": []any{map[string]any{"name": "LOG", "value": "info"}},
	}}, "spec", "template", "spec", "containers"))
	require.NoError(t, unstructured.SetNestedField(b.Object, map[string]any{"app": "web", "istio.io/rev": "canary"}, "spec", "template", "metadata", "labels"))

	assert.Equal(t, drift.SpecHash(a), drift.SpecHash(b))
	assert.NotEqual(t, drift.TemplateYAML(a), drift.TemplateYAML(b), "the diff does show them")
	assert.Len(t, drift.SpecHash(a), 12)
	assert.Empty(t, drift.SpecHash(&unstructured.Unstructured{Object: map[string]any{"kind": "Deployment"}}), "no template, no hash")
}

func TestDiff(t *testing.T) {
	use1, euw1, apse2 := web(), web(), web()
	require.NoError(t, unstructured.SetNestedField(euw1.Object, []any{map[string]any{
		"name": "app", "image": "img:2",
		"env": []any{map[string]any{"name": "LOG", "value": "info"}},
	}}, "spec", "template", "spec", "containers"))
	// Differs only where it may: no diff for this one.
	require.NoError(t, unstructured.SetNestedField(apse2.Object, "now", "spec", "template", "metadata", "annotations", "kubectl.kubernetes.io/restartedAt"))

	out := drift.Diff(order, map[string]string{"use1": "us-east (primary)"}, map[string]*unstructured.Unstructured{
		"use1": use1, "euw1": euw1, "apse2": apse2,
	})

	assert.Contains(t, out, "--- us-east (primary)\n")
	assert.Contains(t, out, "+++ euw1\n")
	assert.Contains(t, out, "-    image: img:1\n")
	assert.Contains(t, out, "+    image: img:2\n")
	assert.NotContains(t, out, "apse2")
	assert.NotContains(t, out, "Not present")

	t.Run("missing-and-first-present", func(t *testing.T) {
		out := drift.Diff(order, nil, map[string]*unstructured.Unstructured{"euw1": euw1, "apse2": use1})
		assert.True(t, strings.HasPrefix(out, "--- euw1\n+++ apse2\n"), out)
		assert.Contains(t, out, "Not present in: use1")
	})

	t.Run("identical", func(t *testing.T) {
		assert.Empty(t, drift.Diff(order, nil, map[string]*unstructured.Unstructured{"use1": use1, "euw1": web(), "apse2": web()}))
	})
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"testing"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestValidateSpecs(t *testing.T) {
	require.NoError(t, render.ValidateSpecs())
	assert.Len(t, render.RegisteredSpecNames(), 10)
}

func TestSpecRendererFixtures(t *testing.T) {
	cases := []struct {
		spec       string
		fixture    string
		ns         string
		wantID     string
		wantPrefix model1.Fields
	}{
		{
			spec:       "sa",
			fixture:    "sa",
			wantID:     "default/blee",
			wantPrefix: model1.Fields{"default", "blee", "2"},
		},
		{
			spec:       "sc",
			fixture:    "sc",
			wantID:     "-/standard",
			wantPrefix: model1.Fields{"standard (default)", "kubernetes.io/gce-pd", "Delete", "Immediate", "true"},
		},
		{
			spec:       "cr",
			fixture:    "cr",
			ns:         "-",
			wantID:     "-/blee",
			wantPrefix: model1.Fields{"blee"},
		},
		{
			spec:       "crb",
			fixture:    "crb",
			ns:         "-",
			wantID:     "-/blee",
			wantPrefix: model1.Fields{"blee", "blee", "User", "fernand"},
		},
		{
			spec:       "ro",
			fixture:    "ro",
			wantID:     "default/blee",
			wantPrefix: model1.Fields{"default", "blee"},
		},
		{
			spec:       "rob",
			fixture:    "rb",
			wantID:     "default/blee",
			wantPrefix: model1.Fields{"default", "blee", "blee", "SvcAcct", "fernand"},
		},
		{
			spec:       "pdb",
			fixture:    "pdb",
			wantID:     "default/fred",
			wantPrefix: model1.Fields{"default", "fred", "2", render.NAValue, "0", "0", "2", "0"},
		},
		{
			spec:       "ep",
			fixture:    "ep",
			wantID:     "ns-1/blee",
			wantPrefix: model1.Fields{"ns-1", "blee", "10.0.0.67:8080"},
		},
		{
			spec:       "eps",
			fixture:    "eps",
			wantID:     "blee/fred",
			wantPrefix: model1.Fields{"blee", "fred", "IPv4", "4244", "172.20.0.2,172.20.0.3"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.spec, func(t *testing.T) {
			r := render.NewSpecRendererFunc(tc.spec)()
			hdr := r.Header(tc.ns)
			row := model1.NewRow(len(hdr))

			require.NoError(t, r.Render(load(t, tc.fixture), tc.ns, &row))
			assert.Equal(t, tc.wantID, row.ID)
			assert.Len(t, row.Fields, len(hdr))
			assert.Equal(t, tc.wantPrefix, row.Fields[:len(tc.wantPrefix)])
			assert.False(t, row.Age.IsZero(), "Row.Age must be populated for paint-time AGE formatting")
		})
	}
}

func TestSpecRendererConfigMap(t *testing.T) {
	r := render.NewSpecRendererFunc("cm")()
	hdr := r.Header("")
	row := model1.NewRow(len(hdr))
	obj := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1",
		"kind":       "ConfigMap",
		"metadata": map[string]any{
			"name":              "app-cfg",
			"namespace":         "prod",
			"creationTimestamp": "2026-01-01T00:00:00Z",
		},
		"data": map[string]any{"a": "1", "b": "2", "c": "3"},
	}}

	require.NoError(t, r.Render(obj, "", &row))
	assert.Equal(t, "prod/app-cfg", row.ID)
	assert.Len(t, row.Fields, len(hdr))
	assert.Equal(t, model1.Fields{"prod", "app-cfg", "3", ""}, row.Fields[:4])
	assert.False(t, row.Age.IsZero())
}

func TestSpecRendererPodDisruptionBudgetValid(t *testing.T) {
	uu := map[string]struct {
		spec                           map[string]any
		currentHealthy, desiredHealthy int64
		valid                          string
	}{
		"percent-min-ok":  {spec: map[string]any{"minAvailable": "50%"}, currentHealthy: 2, desiredHealthy: 2},
		"percent-min-bad": {spec: map[string]any{"minAvailable": "50%"}, currentHealthy: 1, desiredHealthy: 2, valid: "expected 2 but got 1"},
		"int-min-ok":      {spec: map[string]any{"minAvailable": int64(2)}, currentHealthy: 2, desiredHealthy: 2},
		"int-min-bad":     {spec: map[string]any{"minAvailable": int64(2)}, currentHealthy: 1, desiredHealthy: 2, valid: "expected 2 but got 1"},
		"int-max-ok":      {spec: map[string]any{"maxUnavailable": int64(1)}, currentHealthy: 1, desiredHealthy: 1},
		"int-max-bad":     {spec: map[string]any{"maxUnavailable": int64(1)}, currentHealthy: 0, desiredHealthy: 1, valid: "expected 1 but got 0"},
		"percent-max-bad": {spec: map[string]any{"maxUnavailable": "50%"}, currentHealthy: 1, desiredHealthy: 2, valid: "expected 2 but got 1"},
		"no-budget":       {spec: map[string]any{}, currentHealthy: 0, desiredHealthy: 0},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			o := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "policy/v1",
				"kind":       "PodDisruptionBudget",
				"metadata": map[string]any{
					"name":              "fred",
					"namespace":         "default",
					"creationTimestamp": "2026-01-01T00:00:00Z",
				},
				"spec": u.spec,
				"status": map[string]any{
					"currentHealthy":     u.currentHealthy,
					"desiredHealthy":     u.desiredHealthy,
					"expectedPods":       int64(4),
					"disruptionsAllowed": int64(0),
				},
			}}

			r := render.NewSpecRendererFunc("pdb")()
			row := model1.NewRow(11)
			require.NoError(t, r.Render(o, "", &row))
			assert.Equal(t, u.valid, row.Fields[9])
		})
	}
}

func TestSpecRendererSafetyAndMalformedInputs(t *testing.T) {
	malformed := &unstructured.Unstructured{Object: map[string]any{
		"metadata":             "not-a-map",
		"data":                 12345,
		"secrets":              "not-a-slice",
		"provisioner":          999,
		"reclaimPolicy":        []any{"bad"},
		"volumeBindingMode":    map[string]any{"bad": true},
		"allowVolumeExpansion": "not-a-bool",
		"roleRef":              "not-a-map",
		"subjects":             []any{"not-a-map", map[string]any{"kind": 42, "name": 99}},
		"spec":                 "not-a-map",
		"status":               123,
		"subsets":              []any{123, map[string]any{"addresses": "bad", "ports": "bad"}},
		"addressType":          true,
		"ports":                []any{"bad", map[string]any{"port": "not-an-int"}},
		"endpoints":            []any{"bad", map[string]any{"addresses": 123}},
	}}

	for _, name := range render.RegisteredSpecNames() {
		t.Run(name, func(t *testing.T) {
			r := render.NewSpecRendererFunc(name)()
			hdr := r.Header("")

			// Nil row
			require.Error(t, r.Render(&unstructured.Unstructured{}, "", nil))

			// Nil object & wrong type & typed nil *Unstructured
			var row model1.Row
			require.Error(t, r.Render(nil, "", &row))
			require.Error(t, r.Render("wrong-type", "", &row))
			var nilU *unstructured.Unstructured
			require.Error(t, r.Render(nilU, "", &row))

			// Empty Unstructured (nil Object)
			require.NoError(t, r.Render(&unstructured.Unstructured{}, "", &row))
			assert.Len(t, row.Fields, len(hdr))

			// Empty Object map (missing metadata)
			require.NoError(t, r.Render(&unstructured.Unstructured{Object: map[string]any{}}, "", &row))
			assert.Len(t, row.Fields, len(hdr))

			// Malformed / wrong-typed nested fields must not panic or error
			require.NoError(t, r.Render(malformed, "", &row))
			assert.Len(t, row.Fields, len(hdr))
		})
	}
}

func TestSpecRendererRecoverGuard(t *testing.T) {
	r := render.NewSpecRenderer(render.ResourceSpec{
		Name: "Panicky",
		Columns: []render.FieldSpec{
			{
				Header: model1.HeaderColumn{Name: "BOOM"},
				Extract: func(*unstructured.Unstructured) string {
					panic("unexpected explosion")
				},
			},
		},
	})
	var row model1.Row
	err := r.Render(&unstructured.Unstructured{Object: map[string]any{}}, "", &row)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unexpected explosion")
}

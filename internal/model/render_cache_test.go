// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/duration"
)

func loadFixtures(t *testing.T) []*unstructured.Unstructured {
	t.Helper()

	files, err := filepath.Glob("../render/testdata/*.json")
	require.NoError(t, err)
	require.NotEmpty(t, files)

	var oo []*unstructured.Unstructured
	for i, f := range files {
		raw, err := os.ReadFile(f)
		require.NoError(t, err)
		var o unstructured.Unstructured
		if err := json.Unmarshal(raw, &o); err != nil || len(o.Object) == 0 {
			continue
		}
		o.SetResourceVersion(strconv.Itoa(100 + i))
		oo = append(oo, &o)
	}

	return oo
}

// variants returns the shapes an object is handed to renderers in.
func variants(o *unstructured.Unstructured) []runtime.Object {
	return []runtime.Object{
		o,
		&render.PodWithMetrics{Raw: o},
		&render.NodeWithMetrics{Raw: o, PodCount: 3},
	}
}

// renders tells if the renderer can render the object, the fixtures being
// shaped for one kind of resource.
func renders(r model1.Renderer, o runtime.Object, row *model1.Row) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()

	return r.Render(o, "", row) == nil
}

// TestRendererCachePurity checks, for every renderer of the registry and every
// fixture it can render, that rendering does not modify the object, that it
// does the same thing twice, and that the cache hands out what rendering does.
func TestRendererCachePurity(t *testing.T) {
	fixtures := loadFixtures(t)
	now := time.Now()

	var rendered int
	for gvr := range registry {
		meta, ok := lookupMeta(gvr)
		if !ok || meta.Renderer == nil || meta.Renderer.IsGeneric() {
			continue
		}
		t.Run(gvr.String(), func(t *testing.T) {
			for _, f := range fixtures {
				f.SetCreationTimestamp(metav1.NewTime(now.Add(-3 * time.Hour)))
				for _, o := range variants(f) {
					before := f.DeepCopy()

					var want model1.Row
					if !renders(meta.Renderer, o, &want) {
						continue
					}
					rendered++
					assert.Equal(t, before, f, "%s modified %s", gvr, f.GetKind())

					var again model1.Row
					require.NoError(t, meta.Renderer.Render(o, "", &again))
					assert.Equal(t, want, again, "%s is not deterministic on %s", gvr, f.GetKind())

					rc := model1.NewRenderCache()
					for pass := range 3 {
						rows := make(model1.Rows, 1)
						_, err := model1.HydrateCached("", []runtime.Object{o}, rows, meta.Renderer, rc, now, time.Second)
						require.NoError(t, err)
						assert.Equal(t, want, rows[0], "%s pass %d on %s", gvr, pass, f.GetKind())
					}
				}
			}
		})
	}
	assert.Positive(t, rendered)
}

// TestAgeColumnEqualsStash checks that the AGE column of every row reads the
// age of the time stashed on it: the render cache works out when a row goes
// stale from the one, not from the other.
func TestAgeColumnEqualsStash(t *testing.T) {
	fixtures := loadFixtures(t)
	now := time.Now()

	var checked int
	for gvr := range registry {
		meta, ok := lookupMeta(gvr)
		if !ok || meta.Renderer == nil || meta.Renderer.IsGeneric() {
			continue
		}
		idx, ok := meta.Renderer.Header("").IndexOf("AGE", true)
		if !ok {
			continue
		}
		for _, f := range fixtures {
			f.SetCreationTimestamp(metav1.NewTime(now.Add(-3*time.Hour - 20*time.Minute)))
			for _, o := range variants(f) {
				var row model1.Row
				if !renders(meta.Renderer, o, &row) || row.Age.IsZero() || idx >= len(row.Fields) {
					continue
				}
				checked++
				assert.Equal(t, duration.HumanDuration(time.Since(row.Age)), row.Fields[idx], "%s %s", gvr, f.GetKind())
			}
		}
	}
	assert.Positive(t, checked)
}

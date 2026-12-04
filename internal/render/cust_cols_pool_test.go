// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"sync"
	"testing"

	cfg "github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
)

// TestCustColsNoMutation checks that rendering with custom columns leaves the
// object alone, and that a row does not depend on what was rendered before it,
// as parsers are shared.
func TestCustColsNoMutation(t *testing.T) {
	pods := fakecluster.GenPods(64, 4, 7)
	vs := &cfg.ViewSetting{Columns: []string{
		"NAMESPACE", "NAME", "NODE:.spec.nodeName", "APP:.metadata.labels.app", "IP:.status.podIP", "AGE",
	}}

	fresh := func(p *unstructured.Unstructured) model1.Row {
		r := render.NewPod()
		r.SetViewSetting(vs)
		var row model1.Row
		require.NoError(t, r.Render(&render.PodWithMetrics{Raw: p}, "", &row))

		return row
	}
	want := make([]model1.Row, len(pods))
	for i, p := range pods {
		want[i] = fresh(p)
	}

	copies := make([]*unstructured.Unstructured, len(pods))
	for i, p := range pods {
		copies[i] = p.DeepCopy()
	}

	r := render.NewPod()
	r.SetViewSetting(vs)
	hdr := r.Header("").Clone()
	oo := make([]runtime.Object, len(pods))
	for i, p := range pods {
		oo[i] = &render.PodWithMetrics{Raw: p}
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rows := make(model1.Rows, len(oo))
			assert.NoError(t, model1.Hydrate("", oo, rows, r))
			for i := range rows {
				assert.Equal(t, want[i], rows[i])
			}
		}()
	}
	wg.Wait()

	for i := range pods {
		assert.Equal(t, copies[i], pods[i])
	}
	assert.Equal(t, hdr, r.Header(""))
}

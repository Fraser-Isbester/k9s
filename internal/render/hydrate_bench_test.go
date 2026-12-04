// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"strconv"
	"testing"
	"time"

	cfg "github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"k8s.io/apimachinery/pkg/runtime"
)

func genPodObjects(n int) []runtime.Object {
	pods := fakecluster.GenPods(n, 20, 1)
	oo := make([]runtime.Object, len(pods))
	for i, p := range pods {
		oo[i] = &render.PodWithMetrics{Raw: p}
	}

	return oo
}

func BenchmarkHydratePods(b *testing.B) {
	oo := genPodObjects(10_000)
	r := render.NewPod()
	rr := make(model1.Rows, len(oo))

	b.Run("10k/nocache", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if err := model1.Hydrate("", oo, rr, r); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkHydratePodsCached(b *testing.B) {
	oo := genPodObjects(10_000)
	r := render.NewPod()
	rr := make(model1.Rows, len(oo))
	now := time.Now()

	b.Run("10k/steady", func(b *testing.B) {
		c := model1.NewRenderCache()
		if _, err := model1.HydrateCached("", oo, rr, r, c, now, time.Second); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if _, err := model1.HydrateCached("", oo, rr, r, c, now, time.Second); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("10k/1pct-changed", func(b *testing.B) {
		c := model1.NewRenderCache()
		if _, err := model1.HydrateCached("", oo, rr, r, c, now, time.Second); err != nil {
			b.Fatal(err)
		}
		pods := make([]runtime.Object, len(oo))
		copy(pods, oo)
		b.ReportAllocs()
		b.ResetTimer()
		for n := range b.N {
			for i := 0; i < len(pods); i += 100 {
				p := pods[i].(*render.PodWithMetrics)
				raw := p.Raw.DeepCopy()
				raw.SetResourceVersion(strconv.Itoa(n + 1_000_000))
				pods[i] = &render.PodWithMetrics{Raw: raw}
			}
			if _, err := model1.HydrateCached("", pods, rr, r, c, now, time.Second); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkHydratePodsCustCols(b *testing.B) {
	oo := genPodObjects(10_000)
	r := render.NewPod()
	r.SetViewSetting(&cfg.ViewSetting{Columns: []string{
		"NAMESPACE", "NAME", "NODE:.spec.nodeName", "LABELS:.metadata.labels.app", "IP:.status.podIP", "AGE",
	}})
	rr := make(model1.Rows, len(oo))

	b.Run("10k", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if err := model1.Hydrate("", oo, rr, r); err != nil {
				b.Fatal(err)
			}
		}
	})
}

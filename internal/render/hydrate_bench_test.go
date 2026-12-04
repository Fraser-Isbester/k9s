// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render_test

import (
	"testing"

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

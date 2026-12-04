// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

// nodedFactory serves its nodes for the node resource and its pods for any other.
type nodedFactory struct {
	memFactory
	nodes []runtime.Object
}

func (f *nodedFactory) List(gvr *client.GVR, ns string, wait bool, sel labels.Selector) ([]runtime.Object, error) {
	if gvr == client.NodeGVR {
		return f.nodes, nil
	}

	return f.memFactory.List(gvr, ns, wait, sel)
}

// BenchmarkTableRefreshGPU refreshes 10k pods on a cluster of 100 nodes, none
// of which has GPUs, or all of which have and a tenth of the pods ask for one.
func BenchmarkTableRefreshGPU(b *testing.B) {
	for _, gpus := range []bool{false, true} {
		pods := fakecluster.GenPods(10_000, 20, 1)
		f := &nodedFactory{memFactory: memFactory{objs: make([]runtime.Object, len(pods))}}
		for i := range 100 {
			name := fmt.Sprintf("node-%d", i)
			if gpus {
				f.nodes = append(f.nodes, fakecluster.GPUNode(name, 8))
			} else {
				f.nodes = append(f.nodes, fakecluster.NewObject("v1", "Node", "", name))
			}
		}
		for i, p := range pods {
			if gpus && i%10 == 0 {
				f.objs[i] = fakecluster.GPUPod(p.GetNamespace(), p.GetName(), fmt.Sprintf("node-%d", i%100), 1, time.Now().Add(-time.Hour))
				continue
			}
			f.objs[i] = p
		}
		ta := model.NewTable(client.PodGVR)
		ta.SetNamespace(client.NamespaceAll)
		ta.AddListener(nopListener{})
		ctx := benchCtx(f)
		require.NoError(b, ta.Refresh(ctx))

		b.Run(fmt.Sprintf("pods/10k/gpus=%t/nochange", gpus), func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				if err := ta.Refresh(ctx); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

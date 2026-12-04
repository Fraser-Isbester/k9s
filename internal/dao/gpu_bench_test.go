// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
)

// memListFactory serves nodes and pods from memory, on the connection of a
// cluster that has the metrics source.
type memListFactory struct {
	*watch.Factory
	nodes, pods []runtime.Object
}

func (f *memListFactory) List(gvr *client.GVR, _ string, _ bool, _ labels.Selector) ([]runtime.Object, error) {
	if gvr == client.NodeGVR {
		return f.nodes, nil
	}

	return f.pods, nil
}

// BenchmarkGPUList lists 10k pods, and the nodes, of a cluster of 50 nodes. 10
// of them have 8 GPUs each, or none, a tenth of the pods ask for one, and the exporter
// tells who holds the devices.
func BenchmarkGPUList(b *testing.B) {
	for _, tc := range []struct {
		name         string
		gpus, source bool
	}{
		{"nogpus", false, false},
		{"gpus/nosource", true, false},
		{"gpus/source", true, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := fakecluster.New(b, fakecluster.Options{Name: "bench"})
			var (
				readings []fakecluster.GPUReading
				mf       = &memListFactory{}
			)
			for i := range 50 {
				name := fmt.Sprintf("node-%02d", i)
				n := fakecluster.NewObject("v1", "Node", "", name)
				if tc.gpus && i%5 == 0 {
					n = fakecluster.GPUNode(name, 8)
				}
				n.SetResourceVersion(strconv.Itoa(100 + i))
				mf.nodes = append(mf.nodes, n)
			}
			for i, p := range fakecluster.GenPods(10_000, 20, 1) {
				node := fmt.Sprintf("node-%02d", i%50)
				if i%10 == 0 {
					node = fmt.Sprintf("node-%02d", i/10%10*5)
					p = fakecluster.GPUPod(p.GetNamespace(), p.GetName(), node, 1, time.Now().Add(-time.Hour))
					p.SetResourceVersion(strconv.Itoa(1000 + i))
					readings = append(readings, fakecluster.GPUReading{
						Node: node, UUID: "u" + strconv.Itoa(i), Index: strconv.Itoa(i / 100 % 8), Util: 50,
						MemUsedMiB: 512, MemFreeMiB: 512, Namespace: p.GetNamespace(), Pod: p.GetName(),
					})
				} else {
					require.NoError(b, unstructured.SetNestedField(p.Object, node, "spec", "nodeName"))
				}
				mf.pods = append(mf.pods, p)
			}
			exp := &fakecluster.GPUExporter{Readings: func() []fakecluster.GPUReading { return readings }}
			var answer func(string) (int, string)
			if tc.source {
				answer = exp.Answer
			}
			mf.Factory = gpuFactory(b, c, answer)

			var (
				p dao.Pod
				n dao.Node
			)
			p.Init(mf, client.PodGVR)
			n.Init(mf, client.NodeGVR)
			ctx := context.WithValue(context.Background(), internal.KeyWithMetrics, false)
			// The first pass reads what the source says.
			_, err := p.List(ctx, client.NamespaceAll)
			require.NoError(b, err)

			b.Run("pods", func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					if _, err := p.List(ctx, client.NamespaceAll); err != nil {
						b.Fatal(err)
					}
				}
			})
			b.Run("nodes", func(b *testing.B) {
				b.ReportAllocs()
				for range b.N {
					if _, err := n.List(ctx, ""); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

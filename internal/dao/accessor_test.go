// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao

import (
	"sync"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type tagFactory struct {
	Factory
	tag string
}

func TestAccessorForConcurrent(t *testing.T) {
	const n = 32

	gvrs := []*client.GVR{client.PodGVR, client.DpGVR, client.CmGVR, client.NewGVR("acme.io/v1/widgets")}
	for _, gvr := range gvrs {
		fa, fb := &tagFactory{tag: "a"}, &tagFactory{tag: "b"}
		type result struct {
			acc Accessor
			f   Factory
		}
		res := make([]result, 2*n)

		var wg sync.WaitGroup
		for i := 0; i < n; i++ {
			for j, f := range []Factory{fa, fb} {
				wg.Add(1)
				go func(idx int, f Factory) {
					defer wg.Done()
					a, err := AccessorFor(f, gvr)
					if assert.NoError(t, err) {
						res[idx] = result{acc: a, f: f}
					}
				}(2*i+j, f)
			}
		}
		wg.Wait()

		seen := make(map[Accessor]struct{}, len(res))
		for _, r := range res {
			require.NotNil(t, r.acc)
			fp, ok := r.acc.(interface{ getFactory() Factory })
			require.True(t, ok, "%T has no factory", r.acc)
			assert.Same(t, r.f, fp.getFactory())
			assert.Equal(t, gvr.String(), r.acc.GVR())
			seen[r.acc] = struct{}{}
		}
		assert.Len(t, seen, len(res), "accessors must be distinct instances")
	}
}

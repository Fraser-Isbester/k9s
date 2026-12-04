// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/render"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestResourceMetaFreshInstances(t *testing.T) {
	uu := map[string]*client.GVR{
		"registered":   client.PodGVR,
		"registered2":  client.DpGVR,
		"unregistered": client.NewGVR("acme.io/v1/widgets"),
	}

	for k, gvr := range uu {
		t.Run(k, func(t *testing.T) {
			a, b := resourceMeta(gvr), resourceMeta(gvr)

			require.NotNil(t, a.DAO)
			require.NotNil(t, b.DAO)
			assert.NotSame(t, a.DAO, b.DAO)
			require.NotNil(t, a.Renderer)
			require.NotNil(t, b.Renderer)
			assert.NotSame(t, a.Renderer, b.Renderer)
		})
	}

	// Tree renderers may be zero-sized, so pointer identity is not comparable.
	a := resourceMeta(client.PodGVR)
	assert.IsType(t, &dao.Pod{}, a.DAO)
	assert.IsType(t, render.NewPod(), a.Renderer)
	assert.NotNil(t, a.TreeRenderer)
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao_test

import (
	"context"
	"testing"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/stretchr/testify/assert"
)

func TestWatchedGVRs(t *testing.T) {
	counting := context.WithValue(context.Background(), internal.KeyPodCounting, true)

	uu := map[string]struct {
		acc  dao.Accessor
		ctx  context.Context
		want []dao.WatchedGVR
	}{
		"resource": {
			acc:  new(dao.Resource),
			ctx:  context.Background(),
			want: []dao.WatchedGVR{{GVR: client.DpGVR}},
		},
		"pod": {
			acc:  new(dao.Pod),
			ctx:  context.Background(),
			want: []dao.WatchedGVR{{GVR: client.DpGVR}},
		},
		"node": {
			acc:  new(dao.Node),
			ctx:  context.Background(),
			want: []dao.WatchedGVR{{GVR: client.DpGVR}},
		},
		"node counting pods": {
			acc:  new(dao.Node),
			ctx:  counting,
			want: []dao.WatchedGVR{{GVR: client.DpGVR}, {GVR: client.PodGVR, AllNamespaces: true}},
		},
		"table": {
			acc:  new(dao.Table),
			ctx:  context.Background(),
			want: []dao.WatchedGVR{{GVR: client.DpGVR, Metadata: true}},
		},
		"workload": {acc: new(dao.Workload), ctx: context.Background()},
		"rbac":     {acc: new(dao.Rbac), ctx: context.Background()},
		"policy":   {acc: new(dao.Policy), ctx: context.Background()},
		"subject":  {acc: new(dao.Subject), ctx: context.Background()},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			u.acc.Init(nil, client.DpGVR)
			w, ok := u.acc.(dao.Watched)
			if !assert.True(t, ok) {
				return
			}
			assert.Equal(t, u.want, w.WatchedGVRs(u.ctx))
		})
	}
}

func TestWatchedGVRsUninitialized(t *testing.T) {
	assert.Empty(t, new(dao.Resource).WatchedGVRs(context.Background()))
}

func TestPollingAccessorsAreNotWatched(t *testing.T) {
	for k, acc := range map[string]dao.Accessor{
		"generic": new(dao.Generic),
		"alias":   new(dao.Alias),
	} {
		_, ok := acc.(dao.Watched)
		assert.False(t, ok, k)
	}
}

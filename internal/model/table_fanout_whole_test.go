// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
)

// cacheFactory is a factory whose cache state is set by the test: cache names
// the cache read from, zero when there is none.
type cacheFactory struct {
	dao.Factory
	mx     sync.Mutex
	cache  int
	synced bool
}

func (f *cacheFactory) set(cache int, synced bool) {
	f.mx.Lock()
	defer f.mx.Unlock()
	f.cache, f.synced = cache, synced
}

func (f *cacheFactory) ReadState(*client.GVR, string) (cache any, synced bool) {
	f.mx.Lock()
	defer f.mx.Unlock()
	if f.cache == 0 {
		return nil, false
	}

	return f.cache, f.synced
}

func TestListWhole(t *testing.T) {
	lists := func(f *cacheFactory, during func(n int)) (int, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		var n int
		_, err := listWhole(ctx, f, client.PodGVR, "", func() ([]runtime.Object, error) {
			n++
			if during != nil {
				during(n)
			}
			return nil, nil
		})

		return n, err
	}

	t.Run("no cache is read once", func(t *testing.T) {
		n, err := lists(&cacheFactory{}, nil)
		require.NoError(t, err)
		assert.Equal(t, 1, n)
	})

	t.Run("a synced cache is read once", func(t *testing.T) {
		f := &cacheFactory{}
		f.set(1, true)
		n, err := lists(f, nil)
		require.NoError(t, err)
		assert.Equal(t, 1, n)
	})

	t.Run("a cache that syncs during the read is read again", func(t *testing.T) {
		f := &cacheFactory{}
		n, err := lists(f, func(int) { f.set(1, true) })
		require.NoError(t, err)
		assert.Equal(t, 2, n)
	})

	t.Run("a cache made anew during the read is read again, synced or not", func(t *testing.T) {
		f := &cacheFactory{}
		f.set(1, true)
		n, err := lists(f, func(n int) {
			if n == 1 {
				f.set(2, true)
			}
		})
		require.NoError(t, err)
		assert.Equal(t, 2, n)
	})

	t.Run("a cache forgotten during the read is read again", func(t *testing.T) {
		f := &cacheFactory{}
		f.set(1, true)
		n, err := lists(f, func(n int) {
			if n == 1 {
				f.set(0, false)
			} else {
				f.set(2, true)
			}
		})
		require.NoError(t, err)
		assert.Equal(t, 3, n)
	})

	t.Run("a cache that never syncs is refused", func(t *testing.T) {
		f := &cacheFactory{}
		f.set(1, false)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := listWhole(ctx, f, client.PodGVR, "", func() ([]runtime.Object, error) { return nil, nil })
		require.ErrorIs(t, err, errNotSynced)
	})
}

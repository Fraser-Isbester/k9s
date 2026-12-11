// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
)

// cacheFactory is a factory whose cache state is set by the test.
type cacheFactory struct {
	dao.Factory
	read, synced atomic.Bool
}

func (f *cacheFactory) ReadState(*client.GVR, string) (read, synced bool) {
	return f.read.Load(), f.synced.Load()
}

func TestListWhole(t *testing.T) {
	t.Run("no cache is read once", func(t *testing.T) {
		f, n := &cacheFactory{}, 0
		_, err := listWhole(context.Background(), f, client.PodGVR, "", func() ([]runtime.Object, error) {
			n++
			return nil, nil
		})
		require.NoError(t, err)
		assert.Equal(t, 1, n)
	})

	t.Run("a synced cache is read once", func(t *testing.T) {
		f, n := &cacheFactory{}, 0
		f.read.Store(true)
		f.synced.Store(true)
		_, err := listWhole(context.Background(), f, client.PodGVR, "", func() ([]runtime.Object, error) {
			n++
			return nil, nil
		})
		require.NoError(t, err)
		assert.Equal(t, 1, n)
	})

	t.Run("a cache that syncs during the read is read again", func(t *testing.T) {
		f, n := &cacheFactory{}, 0
		_, err := listWhole(context.Background(), f, client.PodGVR, "", func() ([]runtime.Object, error) {
			n++
			f.read.Store(true)
			f.synced.Store(true)
			return nil, nil
		})
		require.NoError(t, err)
		assert.Equal(t, 2, n)
	})

	t.Run("a cache replaced after the wait is waited for as well", func(t *testing.T) {
		f, n := &cacheFactory{}, 0
		f.read.Store(true)
		go func() {
			time.Sleep(30 * time.Millisecond)
			f.synced.Store(true)
		}()
		_, err := listWhole(context.Background(), f, client.PodGVR, "", func() ([]runtime.Object, error) {
			n++
			if n == 2 {
				// The cache waited for was stopped: this read made a new one.
				f.synced.Store(false)
				go func() {
					time.Sleep(30 * time.Millisecond)
					f.synced.Store(true)
				}()
			}
			return nil, nil
		})
		require.NoError(t, err)
		assert.Equal(t, 3, n)
	})

	t.Run("a cache that never syncs is refused", func(t *testing.T) {
		f := &cacheFactory{}
		f.read.Store(true)
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		defer cancel()
		_, err := listWhole(ctx, f, client.PodGVR, "", func() ([]runtime.Object, error) { return nil, nil })
		require.ErrorIs(t, err, errNotSynced)
	})
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config

import (
	"os"
	"sync"
	"testing"

	"github.com/derailed/k9s/internal/config/data"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/tools/clientcmd/api"
)

type proxyKS struct {
	data.KubeSettings
}

func (proxyKS) GetContext(n string) (*api.Context, error) {
	return &api.Context{Cluster: "cl-" + n}, nil
}

func TestContextProxyConcurrentWithConnectionReset(t *testing.T) {
	k := NewK9s(nil, proxyKS{})
	k.dir = data.NewDir(t.TempDir())

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 200 {
				p, err := k.ContextProxy("fleet-member")
				assert.NoError(t, err)
				assert.Nil(t, p)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for range 200 {
			k.resetConnection(nil, proxyKS{})
		}
	}()
	wg.Wait()
}

func TestContextProxyWritesNothing(t *testing.T) {
	root := t.TempDir()
	k := NewK9s(nil, proxyKS{})
	k.dir = data.NewDir(root)

	p, err := k.ContextProxy("fleet-member")
	require.NoError(t, err)
	assert.Nil(t, p)

	ee, err := os.ReadDir(root)
	require.NoError(t, err)
	assert.Empty(t, ee, "no default config may be generated for a member")
}

// While a switch has the active context without a loaded configuration, a
// lookup for it must not activate it: that would write defaults and touch the
// connection from the caller's goroutine.
func TestContextProxyDoesNotActivateTheActiveContext(t *testing.T) {
	root := t.TempDir()
	k := NewK9s(nil, proxyKS{})
	k.dir = data.NewDir(root)
	k.setActiveContextName("mid-switch")
	require.Nil(t, k.getActiveConfig())

	p, err := k.ContextProxy("mid-switch")
	require.NoError(t, err)
	assert.Nil(t, p)

	assert.Nil(t, k.getActiveConfig(), "the lookup activated the context")
	ee, err := os.ReadDir(root)
	require.NoError(t, err)
	assert.Empty(t, ee)
}

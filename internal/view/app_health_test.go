// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"sync/atomic"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config/mock"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// toggleConn is a connection whose reachability can be flipped.
type toggleConn struct {
	client.Connection
	up atomic.Bool
}

func (c *toggleConn) CheckConnectivity() bool { return c.up.Load() }
func (*toggleConn) ActiveContext() string     { return "ct-1" }
func (*toggleConn) ConnectionOK() bool        { return true }

func TestRefreshClusterFailuresDoNotExit(t *testing.T) {
	cfg := mock.NewMockConfig(t)
	conn := &toggleConn{Connection: mock.NewMockConnection()}
	cfg.SetConnection(conn)

	a := NewApp(cfg)
	a.factory = watch.NewFactory(conn)
	a.clusterModel = model.NewClusterInfo(a.factory, "v", cfg.K9s)
	a.initFleet()
	require.NotNil(t, a.currentSession())

	limit := int(cfg.K9s.MaxConnRetry)
	require.Positive(t, limit)

	// Fail well past the threshold: app must stay up and report Failed.
	for range limit + 3 {
		require.Error(t, a.refreshCluster(t.Context()))
	}
	assert.Equal(t, fleet.Failed, a.currentSession().Health())
	assert.False(t, a.ConOK())
	assert.Empty(t, ExitStatus)
}

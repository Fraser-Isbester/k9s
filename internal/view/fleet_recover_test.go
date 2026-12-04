// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"sync/atomic"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// startCounter counts how often the view is started.
type startCounter struct {
	ResourceViewer
	starts atomic.Int32
}

func (c *startCounter) Start() { c.starts.Add(1) }
func (*startCounter) Stop()    {}

// A cluster that is back is counted ready as the table on top lists again, not
// at the table's next tick.
func TestRecoveredClusterListsAgainAtOnce(t *testing.T) {
	e := newRouteEnv(t)
	top := &startCounter{ResourceViewer: e.browser(t, client.PodGVR)}
	e.app.Content.Push(top)
	e.failCluster(t, e.b)
	assert.Zero(t, top.starts.Load(), "nothing is listed again while it is down")

	e.b.SetReachable(true)
	e.app.checkFleet(t.Context())
	s, ok := e.app.Fleet().Get(cB)
	require.True(t, ok)
	require.Equal(t, fleet.Ready, s.Health())
	assert.Equal(t, int32(1), top.starts.Load())
}

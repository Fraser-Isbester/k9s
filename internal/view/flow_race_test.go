// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// The flow model reads the clusters of the fleet from its own goroutines, while
// the screen's thread switches the connection: what it reads is not torn.
func TestFlowClustersReadWhileTheConnectionSwitches(t *testing.T) {
	e := newFleetApp(t, false, "alpha", "beta")
	a := e.app
	// Without a session, the members are the one cluster the app talks to.
	a.fleet.Remove("alpha")

	var (
		stop atomic.Bool
		wg   sync.WaitGroup
	)
	wg.Go(func() {
		for !stop.Load() {
			_ = a.flowClusters()
		}
	})
	for _, n := range []string{"beta", "alpha", "beta"} {
		_, err := a.swapConnection(n)
		require.NoError(t, err)
		for _, s := range a.fleet.Sessions() {
			a.fleet.Remove(s.Name())
		}
	}
	stop.Store(true)
	wg.Wait()
}

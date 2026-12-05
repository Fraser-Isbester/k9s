// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleet_test

import (
	"context"
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSessionActivate(t *testing.T) {
	f, cc := setup(t, fleet.Options{}, "east", "west")
	require.NoError(t, f.Dial(context.Background(), "east"))

	s, ok := f.Get("east")
	require.True(t, ok)
	assert.True(t, s.Activate("default"))
	_, err := s.Meta().MetaFor(client.PodGVR)
	require.NoError(t, err)
	assert.Equal(t, []string{"pod-east"}, podNames(t, s.Factory()))

	// Activating again restarts the factory without harm.
	assert.True(t, s.Activate("default"))
	assert.Equal(t, []string{"pod-east"}, podNames(t, s.Factory()))

	cc["west"].SetReachable(false)
	require.NoError(t, f.Dial(context.Background(), "west"))
	w, ok := f.Get("west")
	require.True(t, ok)
	assert.False(t, w.Activate("default"), "never connected")
}

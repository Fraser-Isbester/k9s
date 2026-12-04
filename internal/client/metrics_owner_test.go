// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestDialMetricsPerConnection(t *testing.T) {
	a, b := NewTestAPIClient(), NewTestAPIClient()

	ma, mb := DialMetrics(a), DialMetrics(b)
	assert.NotSame(t, ma, mb)
	assert.Same(t, ma, DialMetrics(a))
	assert.Same(t, mb, DialMetrics(b))

	a.reset()
	assert.NotSame(t, ma, DialMetrics(a))
	assert.Same(t, mb, DialMetrics(b))
}

func TestDialMetricsNonOwningConnection(t *testing.T) {
	// A connection that doesn't own a server gets a fresh one.
	var c Connection = struct{ Connection }{NewTestAPIClient()}
	m1, m2 := DialMetrics(c), DialMetrics(c)
	assert.NotSame(t, m1, m2)
}

func TestMetricsCacheIsolation(t *testing.T) {
	a, b := NewTestAPIClient(), NewTestAPIClient()
	ma, mb := DialMetrics(a), DialMetrics(b)

	ma.cache.Add("k", "v", time.Minute)
	_, ok := ma.cache.Get("k")
	assert.True(t, ok)
	_, ok = mb.cache.Get("k")
	assert.False(t, ok)
}

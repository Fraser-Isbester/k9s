// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestReason(t *testing.T) {
	tests := map[string]struct {
		err  error
		want string
	}{
		"none":     {nil, ""},
		"timeout":  {fmt.Errorf("query: %w", context.DeadlineExceeded), "timeout"},
		"canceled": {fmt.Errorf("query: %w", context.Canceled), "canceled"},
		"deepest":  {fmt.Errorf("batch: %w", fmt.Errorf("get: %w", errors.New("pods is forbidden"))), "pods is forbidden"},
		"one line": {errors.New("a\n  b\tc"), "a b c"},
		"long":     {errors.New(strings.Repeat("é", 200)), strings.Repeat("é", maxReason-1) + "…"},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, tt.want, Reason(tt.err))
		})
	}
}

func TestLoadIsOneFigure(t *testing.T) {
	s := Sample{Basis: BasisRequests, Inbound: map[string]float64{"a": 3, "b": 4, "c": -1}}
	v, ok := s.Load().Get()
	assert.True(t, ok)
	assert.InDelta(t, 7, v, 0)
	assert.False(t, (&Sample{Basis: BasisRequests}).Load().Known(), "not queried is not zero")
	assert.InDelta(t, 5, mustGet(t, (&Sample{Basis: BasisCPU, CPU: Some(5)}).Load()), 0)

	l := Lane{Basis: BasisRequests, RPS: Some(7), CPU: Some(1)}
	assert.InDelta(t, 7, mustGet(t, l.Load()), 0)
	l.Basis = BasisCPU
	assert.InDelta(t, 1, mustGet(t, l.Load()), 0)
}

func mustGet(t *testing.T, m Measure) float64 {
	t.Helper()
	v, ok := m.Get()
	assert.True(t, ok)

	return v
}

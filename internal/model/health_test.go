// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"sync"
	"testing"

	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
)

func TestHealthTracker(t *testing.T) {
	type step struct {
		ok      bool
		state   model.Health
		changed bool
	}
	uu := map[string]struct {
		failAfter int
		steps     []step
	}{
		"connecting-ready": {3, []step{{true, model.Ready, true}, {true, model.Ready, false}}},
		"ready-degraded-failed": {3, []step{
			{true, model.Ready, true},
			{false, model.Degraded, true},
			{false, model.Degraded, false},
			{false, model.Failed, true},
			{false, model.Failed, false},
		}},
		"connecting-degraded": {3, []step{{false, model.Degraded, true}}},
		"failed-ready":        {2, []step{{false, model.Degraded, true}, {false, model.Failed, true}, {true, model.Ready, true}}},
		"counter-reset": {2, []step{
			{false, model.Degraded, true},
			{true, model.Ready, true},
			{false, model.Degraded, true},
			{true, model.Ready, true},
		}},
		"degraded-ready": {3, []step{{false, model.Degraded, true}, {true, model.Ready, true}}},
		"fail-after-one": {1, []step{{false, model.Failed, true}}},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			h := model.NewHealthTracker(u.failAfter)
			assert.Equal(t, model.Connecting, h.State())
			for i, s := range u.steps {
				st, ch := h.Observe(s.ok)
				assert.Equal(t, s.state, st, "step %d", i)
				assert.Equal(t, s.changed, ch, "step %d", i)
				assert.Equal(t, s.state, h.State(), "step %d", i)
			}
		})
	}
}

func TestHealthString(t *testing.T) {
	assert.Equal(t, "connecting", model.Connecting.String())
	assert.Equal(t, "ready", model.Ready.String())
	assert.Equal(t, "degraded", model.Degraded.String())
	assert.Equal(t, "failed", model.Failed.String())
}

func TestHealthTrackerConcurrent(t *testing.T) {
	h := model.NewHealthTracker(5)
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				h.Observe((i+j)%3 != 0)
				_ = h.State()
			}
		}()
	}
	wg.Wait()
	st, _ := h.Observe(true)
	assert.Equal(t, model.Ready, st)
}

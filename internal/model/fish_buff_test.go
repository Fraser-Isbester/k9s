// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"sort"
	"sync"
	"testing"

	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
)

func TestFishAdd(t *testing.T) {
	m := mockSuggestionListener{}

	f := model.NewFishBuff(' ', model.FilterBuffer)
	f.AddListener(&m)
	f.SetSuggestionFn(func(string) sort.StringSlice {
		return sort.StringSlice{"blee", "brew"}
	})
	f.Add('b')
	f.SetActive(true)

	assert.True(t, m.getActive())
	assert.Equal(t, 1, m.getChangeCount())
	assert.Equal(t, 1, m.getSuggCount())
	assert.Equal(t, "blee", m.getSuggestion())

	c, ok := f.CurrentSuggestion()
	assert.True(t, ok)
	assert.Equal(t, "blee", c)

	c, ok = f.NextSuggestion()
	assert.True(t, ok)
	assert.Equal(t, "brew", c)

	c, ok = f.PrevSuggestion()
	assert.True(t, ok)
	assert.Equal(t, "blee", c)
}

func TestFishDelete(t *testing.T) {
	m := mockSuggestionListener{}

	f := model.NewFishBuff(' ', model.FilterBuffer)
	f.AddListener(&m)
	f.SetSuggestionFn(func(string) sort.StringSlice {
		return sort.StringSlice{"blee", "duh"}
	})
	f.Add('a')
	f.Delete()
	f.SetActive(true)

	assert.Equal(t, 2, m.getChangeCount())
	assert.Equal(t, 3, m.getSuggCount())
	assert.True(t, m.getActive())
	assert.Equal(t, "blee", m.getSuggestion())

	c, ok := f.CurrentSuggestion()
	assert.True(t, ok)
	assert.Equal(t, "blee", c)

	c, ok = f.NextSuggestion()
	assert.True(t, ok)
	assert.Equal(t, "duh", c)

	c, ok = f.PrevSuggestion()
	assert.True(t, ok)
	assert.Equal(t, "blee", c)
}

// Helpers...

// mockSuggestionListener is notified from the buffer's own goroutines, hence
// the lock.
type mockSuggestionListener struct {
	mx                     sync.Mutex
	changeCount, suggCount int
	suggestion, text       string
	active                 bool
}

func (m *mockSuggestionListener) getChangeCount() int {
	m.mx.Lock()
	defer m.mx.Unlock()

	return m.changeCount
}

func (m *mockSuggestionListener) getSuggCount() int {
	m.mx.Lock()
	defer m.mx.Unlock()

	return m.suggCount
}

func (m *mockSuggestionListener) getSuggestion() string {
	m.mx.Lock()
	defer m.mx.Unlock()

	return m.suggestion
}

func (m *mockSuggestionListener) getActive() bool {
	m.mx.Lock()
	defer m.mx.Unlock()

	return m.active
}

func (m *mockSuggestionListener) BufferChanged(_, _ string) {
	m.mx.Lock()
	defer m.mx.Unlock()

	m.changeCount++
}

func (m *mockSuggestionListener) BufferCompleted(text, suggest string) {
	m.mx.Lock()
	defer m.mx.Unlock()

	if m.suggestion != suggest {
		m.suggCount++
	}
	m.text, m.suggestion = text, suggest
}

func (m *mockSuggestionListener) BufferActive(state bool, _ model.BufferKind) {
	m.mx.Lock()
	defer m.mx.Unlock()

	m.active = state
}

func (m *mockSuggestionListener) SuggestionChanged(_, sugg string) {
	m.mx.Lock()
	defer m.mx.Unlock()

	m.suggestion = sugg
	m.suggCount++
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"strings"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/tcell/v2"
	"github.com/stretchr/testify/assert"
)

type inputEnv struct {
	t    *testing.T
	in   *agentInput
	sent []string
	now  time.Time
	gap  time.Duration
}

func newInputEnv(t *testing.T) *inputEnv {
	t.Helper()
	e := &inputEnv{t: t, in: newAgentInput(newAgentTheme(config.NewStyles()), false), now: time.Now(), gap: time.Second}
	e.in.clock = func() time.Time {
		e.now = e.now.Add(e.gap)

		return e.now
	}
	e.in.width = 40
	e.in.submit = func(s string) { e.sent = append(e.sent, s) }

	return e
}

func (e *inputEnv) key(k tcell.Key, m tcell.ModMask) {
	e.in.handle(tcell.NewEventKey(k, 0, m))
}

func (e *inputEnv) typ(s string) {
	for _, r := range s {
		e.in.handle(tcell.NewEventKey(tcell.KeyRune, r, tcell.ModNone))
	}
}

func TestInputTypesAndSends(t *testing.T) {
	e := newInputEnv(t)
	e.typ("hello")
	assert.Equal(t, "hello", e.in.Text())
	e.key(tcell.KeyEnter, tcell.ModNone)
	assert.Equal(t, []string{"hello"}, e.sent)
}

func TestInputIgnoresBlankSend(t *testing.T) {
	e := newInputEnv(t)
	e.typ("   ")
	e.key(tcell.KeyEnter, tcell.ModNone)
	assert.Empty(t, e.sent)
}

func TestInputNewlines(t *testing.T) {
	uu := map[string]struct {
		k tcell.Key
		m tcell.ModMask
	}{
		"ctrl-j":    {tcell.KeyCtrlJ, tcell.ModNone},
		"alt-enter": {tcell.KeyEnter, tcell.ModAlt},
		"shift":     {tcell.KeyEnter, tcell.ModShift},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			e := newInputEnv(t)
			e.typ("a")
			e.key(u.k, u.m)
			e.typ("b")
			assert.Equal(t, "a\nb", e.in.Text())
			assert.Empty(t, e.sent)
		})
	}
}

func TestInputPasteBurstKeepsEnterAsNewline(t *testing.T) {
	e := newInputEnv(t)
	e.gap = time.Millisecond
	e.typ("one")
	e.key(tcell.KeyEnter, tcell.ModNone)
	e.typ("two")
	assert.Equal(t, "one\ntwo", e.in.Text())
	assert.Empty(t, e.sent)

	e.gap = time.Second
	e.key(tcell.KeyEnter, tcell.ModNone)
	assert.Equal(t, []string{"one\ntwo"}, e.sent)
}

func TestInputEditing(t *testing.T) {
	e := newInputEnv(t)
	e.typ("foo bar baz")
	e.key(tcell.KeyCtrlW, tcell.ModNone)
	assert.Equal(t, "foo bar ", e.in.Text())
	e.key(tcell.KeyBackspace2, tcell.ModNone)
	assert.Equal(t, "foo bar", e.in.Text())
	e.key(tcell.KeyCtrlA, tcell.ModNone)
	e.typ(">")
	assert.Equal(t, ">foo bar", e.in.Text())
	e.key(tcell.KeyCtrlK, tcell.ModNone)
	assert.Equal(t, ">", e.in.Text())
	e.typ("xy")
	e.key(tcell.KeyCtrlU, tcell.ModNone)
	assert.Empty(t, e.in.Text())
}

func TestInputCursorMoves(t *testing.T) {
	e := newInputEnv(t)
	e.typ("ab cd")
	e.key(tcell.KeyLeft, tcell.ModNone)
	e.key(tcell.KeyLeft, tcell.ModNone)
	e.typ("-")
	assert.Equal(t, "ab -cd", e.in.Text())
	e.key(tcell.KeyHome, tcell.ModNone)
	e.key(tcell.KeyDelete, tcell.ModNone)
	assert.Equal(t, "b -cd", e.in.Text())
	for range 20 {
		e.key(tcell.KeyLeft, tcell.ModNone)
	}
	e.typ("^")
	assert.Equal(t, "^b -cd", e.in.Text())
}

func TestInputHistory(t *testing.T) {
	e := newInputEnv(t)
	e.in.Remember("first")
	e.in.Remember("second")
	e.in.Remember("second")
	assert.Equal(t, []string{"first", "second"}, e.in.History())

	e.typ("draft")
	e.key(tcell.KeyUp, tcell.ModNone)
	assert.Equal(t, "second", e.in.Text())
	e.key(tcell.KeyUp, tcell.ModNone)
	assert.Equal(t, "first", e.in.Text())
	e.key(tcell.KeyUp, tcell.ModNone)
	assert.Equal(t, "first", e.in.Text())
	e.key(tcell.KeyDown, tcell.ModNone)
	assert.Equal(t, "second", e.in.Text())
	e.key(tcell.KeyDown, tcell.ModNone)
	assert.Equal(t, "draft", e.in.Text())
}

func TestInputHistoryIsBounded(t *testing.T) {
	e := newInputEnv(t)
	for i := range inputHistoryMax + 20 {
		e.in.Remember(strings.Repeat("x", i+1))
	}
	assert.Len(t, e.in.History(), inputHistoryMax)
}

func TestInputDisabledTakesNoKeys(t *testing.T) {
	e := newInputEnv(t)
	e.in.disabled = true
	e.typ("abc")
	e.key(tcell.KeyEnter, tcell.ModNone)
	assert.Empty(t, e.in.Text())
	assert.Empty(t, e.sent)
}

func TestInputGrowsToFiveRows(t *testing.T) {
	e := newInputEnv(t)
	assert.Equal(t, 1, e.in.Rows(40))
	for range 9 {
		e.typ("x")
		e.key(tcell.KeyCtrlJ, tcell.ModNone)
	}
	assert.Equal(t, 5, e.in.Rows(40))
}

func TestInputWrapsLongLines(t *testing.T) {
	e := newInputEnv(t)
	e.typ(strings.Repeat("w", 50))
	assert.Equal(t, 2, e.in.Rows(30))
}

func TestInputTakesEveryPrintableKey(t *testing.T) {
	e := newInputEnv(t)
	e.typ("?:/-[ ]ü世")
	assert.Equal(t, "?:/-[ ]ü世", e.in.Text())
}

func TestInputLimit(t *testing.T) {
	e := newInputEnv(t)
	e.in.SetText(strings.Repeat("a", 30000))
	assert.LessOrEqual(t, len([]rune(e.in.Text())), 20000)
}

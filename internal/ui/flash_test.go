// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui_test

import (
	"context"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/config/mock"
	"github.com/derailed/k9s/internal/model"
	"github.com/derailed/k9s/internal/ui"
	"github.com/stretchr/testify/assert"
)

func TestFlash(t *testing.T) {
	const delay = 10 * time.Millisecond
	uu := map[string]struct {
		l    model.FlashLevel
		i, e string
	}{
		"info": {l: model.FlashInfo, i: "hello", e: "😎 hello\n"},
		"warn": {l: model.FlashWarn, i: "hello", e: "😗 hello\n"},
		"err":  {l: model.FlashErr, i: "hello", e: "😡 hello\n"},
	}

	a := ui.NewApp(mock.NewMockConfig(t), "test")
	f := ui.NewFlash(a)
	f.SetTestMode(true)

	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				f.Watch(ctx, a.Flash().Channel())
			}()

			a.Flash().SetMessage(u.l, u.i)
			// Wait until the watcher has picked up the message, then stop it so
			// its widget writes happen-before our read below.
			for len(a.Flash().Channel()) > 0 {
				time.Sleep(time.Millisecond)
			}
			time.Sleep(delay)
			cancel()
			<-done
			assert.Equal(t, u.e, f.GetText(false))
		})
	}
}

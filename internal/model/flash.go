// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/slogs"
)

const (
	// DefaultFlashDelay sets the flash clear delay.
	DefaultFlashDelay = 6 * time.Second

	// FlashInfo represents an info message.
	FlashInfo FlashLevel = iota
	// FlashWarn represents an warning message.
	FlashWarn
	// FlashErr represents an error message.
	FlashErr
)

// LevelMessage tracks a message and severity.
type LevelMessage struct {
	Level FlashLevel
	Text  string
}

func newClearMessage() LevelMessage {
	return LevelMessage{}
}

// IsClear returns true if message is empty.
func (l LevelMessage) IsClear() bool {
	return l.Text == ""
}

// FlashLevel represents flash message severity.
type FlashLevel int

// FlashChan represents a flash event channel.
type FlashChan chan LevelMessage

// FlashListener represents a text model listener.
type FlashListener interface {
	// FlashChanged notifies the model changed.
	FlashChanged(FlashLevel, string)

	// FlashCleared notifies when the filter changed.
	FlashCleared()
}

// Flash represents a flash message model.
type Flash struct {
	// mx guards cancel: messages are flashed from any goroutine.
	mx      sync.Mutex
	cancel  context.CancelFunc
	delay   time.Duration
	msgChan chan LevelMessage
	// say, if set, tells what an error is to say on screen, see SetHumanizer.
	say func(error) (string, bool)
}

// SetHumanizer sets what turns an error into what the user reads, for the
// errors it knows. It tells whether it does.
func (f *Flash) SetHumanizer(say func(error) (string, bool)) {
	f.mx.Lock()
	defer f.mx.Unlock()

	f.say = say
}

func (f *Flash) humanize(err error) string {
	f.mx.Lock()
	say := f.say
	f.mx.Unlock()
	if say != nil {
		if msg, ok := say(err); ok {
			return msg
		}
	}

	return err.Error()
}

// NewFlash returns a new instance.
func NewFlash(dur time.Duration) *Flash {
	return &Flash{
		delay:   dur,
		msgChan: make(FlashChan, 3),
	}
}

// Channel returns the flash channel.
func (f *Flash) Channel() FlashChan {
	return f.msgChan
}

// Info displays an info flash message.
func (f *Flash) Info(msg string) {
	f.SetMessage(FlashInfo, msg)
}

// Infof displays a formatted info flash message.
func (f *Flash) Infof(fmat string, args ...any) {
	f.Info(fmt.Sprintf(fmat, args...))
}

// Warn displays a warning flash message.
func (f *Flash) Warn(msg string) {
	slog.Warn(msg)
	f.SetMessage(FlashWarn, msg)
}

// Warnf displays a formatted warning flash message.
func (f *Flash) Warnf(fmat string, args ...any) {
	f.Warn(fmt.Sprintf(fmat, args...))
}

// Err displays an error flash message.
func (f *Flash) Err(err error) {
	slog.Error("Flash error", slogs.Error, err)
	f.SetMessage(FlashErr, f.humanize(err))
}

// Errf displays a formatted error flash message.
func (f *Flash) Errf(fmat string, args ...any) {
	var err error
	for _, a := range args {
		if e, ok := a.(error); ok {
			err = e
		}
	}
	msg := fmt.Sprintf(fmat, args...)
	slog.Error("Flash error",
		slogs.Error, err,
		slogs.Message, msg,
	)
	if err != nil {
		// What the error says for itself is replaced, the rest of the message is not.
		if h := f.humanize(err); h != err.Error() {
			msg = strings.Replace(msg, err.Error(), h, 1)
		}
	}
	f.SetMessage(FlashErr, msg)
}

// Clear clears the flash message.
func (f *Flash) Clear() {
	f.fireCleared()
}

// SetMessage sets the flash level message.
func (f *Flash) SetMessage(level FlashLevel, msg string) {
	// A cluster qualified path is for the app, not for the screen.
	msg = client.ScrubClusterSep(msg)
	lm := LevelMessage{Level: level, Text: msg}

	f.mx.Lock()
	if f.cancel != nil {
		f.cancel()
	}
	ctx, cancel := context.WithCancel(context.Background())
	f.cancel = cancel
	f.mx.Unlock()

	f.msgChan <- lm
	go f.refresh(ctx)
}

func (f *Flash) refresh(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(f.delay):
			f.fireCleared()
			return
		}
	}
}

func (f *Flash) fireCleared() {
	f.msgChan <- newClearMessage()
}

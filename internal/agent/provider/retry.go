// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/cenkalti/backoff/v4"
	"github.com/derailed/k9s/internal/agent"
)

const (
	maxRetries     = 2
	maxErrorBody   = 64 * 1024
	maxErrorText   = 500
	statusOverload = 529
)

// Timings tests shorten.
var (
	retryBase     = 500 * time.Millisecond
	maxRetryAfter = 20 * time.Second
)

// watch is an idle timer over a request: it cancels the request when nothing
// happened for d. Every activity pushes the deadline back.
type watch struct {
	d      time.Duration
	cancel context.CancelFunc

	mx    sync.Mutex
	timer *time.Timer
	fired bool
}

func newWatch(d time.Duration, cancel context.CancelFunc) *watch {
	return &watch{d: d, cancel: cancel}
}

func (w *watch) reset() {
	w.mx.Lock()
	defer w.mx.Unlock()

	if w.timer == nil {
		w.timer = time.AfterFunc(w.d, w.fire)
		return
	}
	w.timer.Reset(w.d)
}

func (w *watch) fire() {
	w.mx.Lock()
	w.fired = true
	w.mx.Unlock()
	w.cancel()
}

func (w *watch) stop() {
	w.mx.Lock()
	defer w.mx.Unlock()

	if w.timer != nil {
		w.timer.Stop()
	}
}

func (w *watch) idle() bool {
	w.mx.Lock()
	defer w.mx.Unlock()

	return w.fired
}

func (w *watch) idleError() error {
	return fmt.Errorf("no data from the model endpoint for %s", w.d)
}

// body is a response body that feeds the idle timer.
type body struct {
	rc io.ReadCloser
	w  *watch
}

func (b *body) Read(p []byte) (int, error) {
	n, err := b.rc.Read(p)
	if err != nil && b.w.idle() {
		return n, b.w.idleError()
	}
	b.w.reset()

	return n, err
}

func (b *body) Close() error { return b.rc.Close() }

// post sends payload to u, retrying throttling and server errors before the
// first byte. Its errors never carry the url, which may hold query parameters.
func (b *base) post(ctx context.Context, u string, payload []byte, w *watch, auth func(http.Header, string)) (*http.Response, error) {
	key, err := b.key.get(ctx)
	if err != nil {
		return nil, err
	}
	bo := backoff.NewExponentialBackOff()
	bo.InitialInterval, bo.MaxElapsedTime = retryBase, 0
	bo.Reset()

	for attempt := 0; ; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, u, bytes.NewReader(payload))
		if err != nil {
			return nil, errors.New("invalid endpoint url")
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "text/event-stream")
		for k, v := range b.cfg.Headers {
			req.Header.Set(k, v)
		}
		auth(req.Header, key)

		w.reset()
		resp, err := b.hc.Do(req)
		if err != nil {
			if w.idle() {
				return nil, w.idleError()
			}
			return nil, b.transportError(ctx, err)
		}
		if resp.StatusCode < http.StatusMultipleChoices {
			resp.Body = &body{rc: resp.Body, w: w}
			return resp, nil
		}
		perr := readError(resp, key)
		if !retryable(resp.StatusCode) || attempt >= maxRetries {
			return nil, perr
		}
		wait := bo.NextBackOff()
		if perr.RetryAfter > 0 {
			wait = min(perr.RetryAfter, maxRetryAfter)
		}
		w.stop()
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (b *base) transportError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		err = ue.Err
	}

	return fmt.Errorf("request to %s failed: %w", b.host, err)
}

func retryable(status int) bool {
	switch status {
	case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, statusOverload:
		return true
	}

	return false
}

// readError turns an error response into a ProviderError and closes it.
func readError(resp *http.Response, key string) *agent.ProviderError {
	defer func() { _ = resp.Body.Close() }()

	raw, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
	pe := &agent.ProviderError{Status: resp.StatusCode, RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"))}

	var env struct {
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(raw, &env) == nil && len(env.Error) > 0 {
		var e struct {
			Type    string `json:"type"`
			Code    any    `json:"code"`
			Message string `json:"message"`
		}
		if json.Unmarshal(env.Error, &e) == nil {
			pe.Type, pe.Message = e.Type, e.Message
			if pe.Type == "" && e.Code != nil {
				pe.Type = fmt.Sprint(e.Code)
			}
		} else {
			pe.Message = string(env.Error)
		}
	}
	if pe.Message == "" {
		pe.Message = strings.TrimSpace(string(raw))
	}
	if pe.Type == "" {
		pe.Type = strings.ToLower(strings.ReplaceAll(http.StatusText(resp.StatusCode), " ", "_"))
	}
	pe.Message = scrub(pe.Message, key)
	if len(pe.Message) > maxErrorText {
		pe.Message = pe.Message[:maxErrorText] + "..."
	}

	return pe
}

// scrub keeps a key an endpoint echoed back out of messages.
func scrub(s, key string) string {
	if key == "" {
		return s
	}

	return strings.ReplaceAll(s, key, "[redacted]")
}

func parseRetryAfter(v string) time.Duration {
	v = strings.TrimSpace(v)
	if v == "" {
		return 0
	}
	if n, err := strconv.ParseFloat(v, 64); err == nil && n >= 0 {
		return time.Duration(n * float64(time.Second))
	}
	if t, err := http.ParseTime(v); err == nil {
		return max(time.Until(t), 0)
	}

	return 0
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package prom is a small Prometheus HTTP API client. It only knows instant
// queries and builds the PromQL k9s needs. It imports nothing from k9s.
package prom

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"time"
)

const (
	queryPath      = "api/v1/query"
	queryRangePath = "api/v1/query_range"
)

// Doer fetches a path of the Prometheus HTTP API, relative to its root.
// On a non 2xx answer it returns the body it got along with a *StatusError, so
// that Prometheus' own error message can be surfaced.
type Doer interface {
	Get(ctx context.Context, path string, params url.Values) ([]byte, error)
}

// StatusError is a transport level failure carrying the HTTP status.
type StatusError struct {
	Status int
	Msg    string
}

// Error implements error.
func (e *StatusError) Error() string {
	if e.Msg != "" {
		return e.Msg
	}

	return fmt.Sprintf("http status %d", e.Status)
}

// Client runs queries against a Prometheus compatible API.
type Client struct {
	do      Doer
	timeout time.Duration
}

// New returns a client sending every query through d. A non zero timeout is
// forwarded to the server, so it gives up when the client does.
func New(d Doer, timeout time.Duration) *Client {
	return &Client{do: d, timeout: timeout}
}

// Instant runs an instant query at time at (zero: server time). It sends
// timeout=<c.timeout> so the server gives up when the client does.
func (c *Client) Instant(ctx context.Context, q string, at time.Time) (Vector, []string, error) {
	params := url.Values{"query": {q}}
	if !at.IsZero() {
		params.Set("time", strconv.FormatFloat(float64(at.UnixMilli())/1000, 'f', 3, 64))
	}
	if c.timeout > 0 {
		params.Set("timeout", c.timeout.String())
	}

	body, err := c.do.Get(ctx, queryPath, params)
	if err != nil {
		var se *StatusError
		if len(body) > 0 && errors.As(err, &se) {
			var ae *APIError
			if _, _, perr := Parse(body); errors.As(perr, &ae) {
				ae.Status = se.Status
				return nil, nil, ae
			}
		}
		return nil, nil, err
	}

	return Parse(body)
}

// Range runs a range query from start to end with step. It sends
// timeout=<c.timeout> so the server gives up when the client does.
func (c *Client) Range(ctx context.Context, q string, start, end time.Time, step time.Duration) (Matrix, []string, error) {
	params := url.Values{
		"query": {q},
		"start": {strconv.FormatFloat(float64(start.UnixMilli())/1000, 'f', 3, 64)},
		"end":   {strconv.FormatFloat(float64(end.UnixMilli())/1000, 'f', 3, 64)},
		"step":  {strconv.FormatFloat(step.Seconds(), 'f', -1, 64)},
	}
	if c.timeout > 0 {
		params.Set("timeout", c.timeout.String())
	}

	body, err := c.do.Get(ctx, queryRangePath, params)
	if err != nil {
		var se *StatusError
		if len(body) > 0 && errors.As(err, &se) {
			var ae *APIError
			if _, _, perr := ParseMatrix(body); errors.As(perr, &ae) {
				ae.Status = se.Status
				return nil, nil, ae
			}
		}
		return nil, nil, err
	}

	return ParseMatrix(body)
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestParseGKEName(t *testing.T) {
	g, ok := ParseGKEName("gke_my-proj_us-central1-a_prod-1")
	require.True(t, ok)
	assert.Equal(t, GKECluster{Project: "my-proj", Location: "us-central1-a", Name: "prod-1"}, g)
	assert.Equal(t, `cluster="prod-1",location="us-central1-a",project_id="my-proj"`, g.Matchers())

	g2, ok := ParseGKEName("gke_proj_us-east1_my_cluster_name")
	require.True(t, ok)
	assert.Equal(t, "my_cluster_name", g2.Name)

	for _, bad := range []string{"", "arn:aws:eks:us-east-1:123:cluster/foo", "gke_onlytwo_parts", "gke__loc_name", "gke_proj__name", "gke_proj_loc_"} {
		_, ok := ParseGKEName(bad)
		assert.False(t, ok, "expected %q to fail", bad)
	}
}

func TestGMPQuerierRateLimitAndTokenRedaction(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	calls := 0
	const secret = "ya29.super-secret-token" //nolint:gosec // a made-up token.

	g := NewGMPQuerier(GKECluster{Project: "p1", Location: "us-central1", Name: "c1"})
	g.now = func() time.Time { return now }
	g.tokenFn = func(context.Context) (string, error) { return secret, nil }
	g.hc = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls++
			assert.Equal(t, "Bearer "+secret, r.Header.Get("Authorization"))
			assert.Contains(t, r.URL.String(), "/v1/projects/p1/location/global/prometheus/api/v1/query")
			body := `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"source_cluster":"c1"},"value":[1700000000,"42"]}]}}`
			return &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(body)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	aa, err := g.QueryBatch(context.Background(), Batch{}, "up")
	require.NoError(t, err)
	require.Len(t, aa, 1)
	assert.Equal(t, 1, calls)

	// Within 15s rate limit: served from cache, no upstream call.
	now = now.Add(10 * time.Second)
	aa2, err := g.QueryBatch(context.Background(), Batch{}, "up")
	require.NoError(t, err)
	require.Len(t, aa2, 1)
	assert.Equal(t, 1, calls)

	// After 15s: queries upstream again.
	now = now.Add(6 * time.Second)
	_, err = g.QueryBatch(context.Background(), Batch{}, "up")
	require.NoError(t, err)
	assert.Equal(t, 2, calls)

	// Token must never leak in error messages.
	g.hc = &http.Client{
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, errors.New("boom with " + secret)
		}),
	}
	now = now.Add(20 * time.Second)
	_, err = g.QueryBatch(context.Background(), Batch{}, "up")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)
}

func TestGMPQuerierServesNoAnswerPastItsAge(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	calls := map[string]int{}
	const secret = "ya29.super-secret-token" //nolint:gosec // a made-up token.

	g := NewGMPQuerier(GKECluster{Project: "p1", Location: "us-central1", Name: "c1"})
	g.now = func() time.Time { return now }
	g.tokenFn = func(context.Context) (string, error) { return secret, nil }
	g.hc = &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls[r.URL.Query().Get("query")]++
			body := `{"status":"success","data":{"resultType":"vector","result":[]}}`
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
		}),
	}
	ask := func(qq ...string) {
		t.Helper()
		_, err := g.QueryBatch(context.Background(), Batch{}, qq...)
		require.NoError(t, err)
	}

	ask("a")
	now = now.Add(16 * time.Second)
	ask("b")
	// Another expression read since does not make the answer of a any younger.
	ask("a", "b")
	assert.Equal(t, 2, calls["a"])
	assert.Equal(t, 1, calls["b"], "b is still fresh: only a is read again")
	assert.Len(t, g.cache, 2, "what can't be served again is not kept")

	// A body that echoes the token never reaches the caller, nor its error.
	g.hc = &http.Client{
		Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			body := `{"status":"error","errorType":"bad_data","error":"denied for ` + secret + `"}`
			return &http.Response{StatusCode: http.StatusForbidden, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
		}),
	}
	now = now.Add(time.Minute)
	_, err := g.QueryBatch(context.Background(), Batch{}, "a")
	require.Error(t, err)
	assert.NotContains(t, err.Error(), secret)
}

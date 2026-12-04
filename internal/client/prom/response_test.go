// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom_test

import (
	"context"
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func load(t *testing.T, name string) []byte {
	t.Helper()

	b, err := os.ReadFile(filepath.Join("testdata", name))
	require.NoError(t, err)

	return b
}

func TestParseVector(t *testing.T) {
	vv, ww, err := prom.Parse(load(t, "cadvisor_vector.json"))
	require.NoError(t, err)
	assert.Empty(t, ww)
	require.Len(t, vv, 3)
	assert.Equal(t, map[string]string{"namespace": "team-a", "pod": "api-7d9f8c6b5-x2x4k", "container": "api"}, vv[0].Labels)
	assert.InDelta(t, 0.0123456789, vv[0].Value, 1e-12)
	assert.Equal(t, time.UnixMilli(1735689600123).UnixMilli(), vv[0].At.UnixMilli())
	assert.InDelta(t, 1.5, vv[2].Value, 0)
}

func TestParseEmpty(t *testing.T) {
	vv, _, err := prom.Parse(load(t, "empty.json"))
	require.NoError(t, err)
	assert.Empty(t, vv)
}

func TestParseScalar(t *testing.T) {
	vv, _, err := prom.Parse(load(t, "scalar.json"))
	require.NoError(t, err)
	require.Len(t, vv, 1)
	assert.InDelta(t, 42, vv[0].Value, 0)
	assert.Empty(t, vv[0].Labels)
}

func TestParseDropsNonFinite(t *testing.T) {
	vv, _, err := prom.Parse(load(t, "nan_inf.json"))
	require.NoError(t, err)
	require.Len(t, vv, 1)
	assert.Equal(t, "ok", vv[0].Labels["pod"])
}

func TestParseSkipsHistograms(t *testing.T) {
	vv, _, err := prom.Parse(load(t, "histogram.json"))
	require.NoError(t, err)
	require.Len(t, vv, 1)
	assert.Equal(t, "ok", vv[0].Labels["pod"])
}

func TestParseWarnings(t *testing.T) {
	vv, ww, err := prom.Parse(load(t, "warnings.json"))
	require.NoError(t, err)
	assert.Len(t, vv, 1)
	assert.Equal(t, []string{"store 10.0.0.1:10901 is slow"}, ww)
}

func TestParseMatrixIsRejected(t *testing.T) {
	_, _, err := prom.Parse(load(t, "matrix.json"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "matrix")
}

func TestParseErrorEnvelope(t *testing.T) {
	_, _, err := prom.Parse(load(t, "error.json"))
	var ae *prom.APIError
	require.ErrorAs(t, err, &ae)
	assert.Equal(t, "bad_data", ae.Type)
	assert.Contains(t, err.Error(), "unexpected end of input")
}

func TestParseGarbage(t *testing.T) {
	uu := map[string]string{
		"not json":      `<html>502 Bad Gateway</html>`,
		"empty":         ``,
		"no status":     `{}`,
		"string result": `{"status":"success","data":{"resultType":"string","result":[1,"x"]}}`,
		"bad value":     `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"abc"]}]}}`,
		"bad sample":    `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":["x",1]}]}}`,
	}

	for k, body := range uu {
		t.Run(k, func(t *testing.T) {
			_, _, err := prom.Parse([]byte(body))
			assert.Error(t, err)
		})
	}
}

type doerFunc func(ctx context.Context, path string, params url.Values) ([]byte, error)

func (f doerFunc) Get(ctx context.Context, path string, params url.Values) ([]byte, error) {
	return f(ctx, path, params)
}

func TestInstantSendsQuery(t *testing.T) {
	var (
		gotPath   string
		gotParams url.Values
	)
	c := prom.New(doerFunc(func(_ context.Context, path string, params url.Values) ([]byte, error) {
		gotPath, gotParams = path, params
		return load(t, "empty.json"), nil
	}), 3*time.Second)

	_, _, err := c.Instant(context.Background(), "up", time.Time{})
	require.NoError(t, err)
	assert.Equal(t, "api/v1/query", gotPath)
	assert.Equal(t, "up", gotParams.Get("query"))
	assert.Equal(t, "3s", gotParams.Get("timeout"))
	assert.False(t, gotParams.Has("time"))

	_, _, err = c.Instant(context.Background(), "up", time.UnixMilli(1735689600500))
	require.NoError(t, err)
	assert.Equal(t, "1735689600.500", gotParams.Get("time"))
}

func TestInstantSurfacesPrometheusErrors(t *testing.T) {
	c := prom.New(doerFunc(func(context.Context, string, url.Values) ([]byte, error) {
		return load(t, "error.json"), &prom.StatusError{Status: 400}
	}), 0)

	_, _, err := c.Instant(context.Background(), "up{", time.Time{})
	var ae *prom.APIError
	require.ErrorAs(t, err, &ae)
	assert.Equal(t, 400, ae.Status)
	assert.Contains(t, err.Error(), "unexpected end of input")
}

func TestInstantKeepsTransportErrors(t *testing.T) {
	uu := map[string]struct {
		body []byte
		err  error
	}{
		"5xx html":   {[]byte(`<html>oops</html>`), &prom.StatusError{Status: 502, Msg: "http status 502 Bad Gateway"}},
		"no body":    {nil, &prom.StatusError{Status: 500}},
		"other err":  {nil, errors.New("connection refused")},
		"4xx no api": {[]byte(`{}`), &prom.StatusError{Status: 404, Msg: "not found"}},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			c := prom.New(doerFunc(func(context.Context, string, url.Values) ([]byte, error) { return u.body, u.err }), 0)
			_, _, err := c.Instant(context.Background(), "up", time.Time{})
			require.Error(t, err)
			assert.Equal(t, u.err.Error(), err.Error())
		})
	}
}

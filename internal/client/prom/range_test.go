// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom_test

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type stubDoer struct {
	gotPath   string
	gotParams url.Values
	body      []byte
	err       error
}

func (s *stubDoer) Get(_ context.Context, path string, params url.Values) ([]byte, error) {
	s.gotPath = path
	s.gotParams = params
	return s.body, s.err
}

func TestParseMatrix(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "matrix.json"))
	require.NoError(t, err)

	m, warnings, err := prom.ParseMatrix(raw)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	require.Len(t, m, 1)
	assert.Equal(t, map[string]string{"pod": "a"}, m[0].Labels)
	require.Len(t, m[0].Points, 2)
	assert.InDelta(t, 1.0, m[0].Points[0].Value, 1e-9)
	assert.Equal(t, time.Unix(1735689600, 0).UTC(), m[0].Points[0].At.UTC())
	assert.InDelta(t, 2.0, m[0].Points[1].Value, 1e-9)
	assert.Equal(t, time.Unix(1735689660, 0).UTC(), m[0].Points[1].At.UTC())
}

func TestParseMatrixDropsNonFinite(t *testing.T) {
	body := []byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"pod":"b"},"values":[[1735689600,"NaN"],[1735689660,"+Inf"],[1735689720,"3.5"]]}]}}`)
	m, _, err := prom.ParseMatrix(body)
	require.NoError(t, err)
	require.Len(t, m, 1)
	require.Len(t, m[0].Points, 1)
	assert.InDelta(t, 3.5, m[0].Points[0].Value, 1e-9)
}

func TestParseMatrixRejectsVector(t *testing.T) {
	body := []byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`)
	_, _, err := prom.ParseMatrix(body)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unsupported result type")
}

func TestClientRange(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "matrix.json"))
	require.NoError(t, err)

	d := &stubDoer{body: raw}
	c := prom.New(d, 5*time.Second)

	start := time.Unix(1735689600, 0).UTC()
	end := time.Unix(1735689900, 0).UTC()
	m, warnings, err := c.Range(context.Background(), "up", start, end, 60*time.Second)
	require.NoError(t, err)
	assert.Empty(t, warnings)
	require.Len(t, m, 1)

	assert.Equal(t, "api/v1/query_range", d.gotPath)
	assert.Equal(t, "up", d.gotParams.Get("query"))
	assert.Equal(t, "1735689600.000", d.gotParams.Get("start"))
	assert.Equal(t, "1735689900.000", d.gotParams.Get("end"))
	assert.Equal(t, "60", d.gotParams.Get("step"))
	assert.Equal(t, "5s", d.gotParams.Get("timeout"))
}

func TestClientRangeAPIError(t *testing.T) {
	d := &stubDoer{
		body: []byte(`{"status":"error","errorType":"bad_data","error":"invalid expression"}`),
		err:  &prom.StatusError{Status: 400, Msg: "bad request"},
	}
	c := prom.New(d, 0)

	_, _, err := c.Range(context.Background(), "bad(", time.Unix(100, 0), time.Unix(200, 0), 10*time.Second)
	var ae *prom.APIError
	require.ErrorAs(t, err, &ae)
	assert.Equal(t, 400, ae.Status)
	assert.Equal(t, "bad_data", ae.Type)
	assert.Equal(t, "invalid expression", ae.Msg)
}

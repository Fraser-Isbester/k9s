// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type fakePromDoer struct {
	fn func(path string, params url.Values) ([]byte, error)
}

func (f fakePromDoer) Get(_ context.Context, path string, params url.Values) ([]byte, error) {
	return f.fn(path, params)
}

func TestPromToolsRegisteredInSpecs(t *testing.T) {
	reg := tools.New(&tools.Options{Fleet: agenttest.NewFleet("east")})
	names := make(map[string]bool)
	for _, s := range reg.Specs() {
		names[s.Name] = true
	}
	assert.True(t, names["prom_query"], "prom_query must be registered")
	assert.True(t, names["fleet_metrics"], "fleet_metrics must be registered")
}

func TestPromQueryInstantAndFanOut(t *testing.T) {
	f := agenttest.NewFleetWith([]string{"east", "west", "down"}, agenttest.Unreachable("down"))
	reg := tools.New(&tools.Options{
		Fleet: f,
		PromClient: func(sess *fleet.Session) (*prom.Client, error) {
			if sess.Context() == "west" {
				return nil, errors.New("prometheus not configured")
			}
			return prom.New(fakePromDoer{fn: func(path string, params url.Values) ([]byte, error) {
				assert.Equal(t, "api/v1/query", path)
				assert.Equal(t, "up", params.Get("query"))
				return []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"api"},"value":[1735689600,"1"]}]}}`), nil
			}}, 5*time.Second), nil
		},
	})

	// Fan-out across all clusters with ["*"].
	res := reg.Call(context.Background(), agent.ToolCall{
		ID:   "c1",
		Name: "prom_query",
		Args: json.RawMessage(`{"clusters":["*"],"query":"up"}`),
	})
	require.False(t, res.IsError, res.Text)

	var got []struct {
		Cluster string `json:"cluster"`
		Series  []struct {
			Labels map[string]string `json:"labels"`
			Value  *float64          `json:"value"`
		} `json:"series"`
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(res.Text), &got))
	require.Len(t, got, 3)

	// Sorted alphabetically: down, east, west.
	assert.Equal(t, "down", got[0].Cluster)
	assert.Contains(t, got[0].Error, "offline")

	assert.Equal(t, "east", got[1].Cluster)
	assert.Empty(t, got[1].Error)
	require.Len(t, got[1].Series, 1)
	assert.Equal(t, "api", got[1].Series[0].Labels["job"])
	require.NotNil(t, got[1].Series[0].Value)
	assert.InDelta(t, 1.0, *got[1].Series[0].Value, 1e-9)

	assert.Equal(t, "west", got[2].Cluster)
	assert.Contains(t, got[2].Error, "prometheus not configured")
}

func TestPromQueryRange(t *testing.T) {
	now := time.Unix(1735693200, 0).UTC()
	f := agenttest.NewFleet("east")
	var gotPath string
	var gotStep string
	reg := tools.New(&tools.Options{
		Fleet: f,
		Now:   func() time.Time { return now },
		PromClient: func(_ *fleet.Session) (*prom.Client, error) {
			return prom.New(fakePromDoer{fn: func(path string, params url.Values) ([]byte, error) {
				gotPath = path
				gotStep = params.Get("step")
				return []byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"pod":"web-1"},"values":[[1735689600,"0.5"],[1735689660,"0.75"]]}]}}`), nil
			}}, 5*time.Second), nil
		},
	})

	res := reg.Call(context.Background(), agent.ToolCall{
		ID:   "c2",
		Name: "prom_query",
		Args: json.RawMessage(`{"cluster":"east","query":"rate(cpu[5m])","start":"1h","step":"1m"}`),
	})
	require.False(t, res.IsError, res.Text)
	assert.Equal(t, "api/v1/query_range", gotPath)
	assert.Equal(t, "60", gotStep)
	assert.Contains(t, res.Text, `"pod": "web-1"`)
	assert.Contains(t, res.Text, `"value": 0.75`)
}

func TestFleetMetricsSummary(t *testing.T) {
	f := agenttest.NewFleetWith([]string{"east", "west", "down"}, agenttest.Unreachable("down"))
	reg := tools.New(&tools.Options{
		Fleet: f,
		PromClient: func(sess *fleet.Session) (*prom.Client, error) {
			if sess.Context() == "west" {
				return nil, errors.New("no prom")
			}
			return prom.New(fakePromDoer{fn: func(_ string, _ url.Values) ([]byte, error) {
				return []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"a"},"value":[1735689600,"1"]},{"metric":{"job":"b"},"value":[1735689600,"0"]}]}}`), nil
			}}, 5*time.Second), nil
		},
	})

	res := reg.Call(context.Background(), agent.ToolCall{
		ID:   "c3",
		Name: "fleet_metrics",
		Args: json.RawMessage(`{}`),
	})
	require.False(t, res.IsError, res.Text)

	var got []struct {
		Cluster       string `json:"cluster"`
		Health        string `json:"health"`
		MetricsSource string `json:"metricsSource"`
		TargetsUp     *int   `json:"targetsUp"`
		TargetsTotal  *int   `json:"targetsTotal"`
		Error         string `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(res.Text), &got))
	require.Len(t, got, 3)

	assert.Equal(t, "down", got[0].Cluster)
	assert.Equal(t, "offline", got[0].Health)

	assert.Equal(t, "east", got[1].Cluster)
	assert.Equal(t, "prom", got[1].MetricsSource)
	require.NotNil(t, got[1].TargetsUp)
	assert.Equal(t, 1, *got[1].TargetsUp)
	require.NotNil(t, got[1].TargetsTotal)
	assert.Equal(t, 2, *got[1].TargetsTotal)

	assert.Equal(t, "west", got[2].Cluster)
	assert.Equal(t, "none", got[2].MetricsSource)
	assert.Contains(t, got[2].Error, "no prom")
}

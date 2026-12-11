// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// specConn is a real API client, named so a fleet adopts it, whose metrics
// source is the given spec.
type specConn struct {
	*client.APIClient
	name string
	mx   *client.MetricsServer
}

// Config hides the (flagless) test config from the fleet.
func (specConn) Config() *client.Config { return nil }

// Metrics is the connection-owned server, built once like a real connection's.
func (c specConn) Metrics() *client.MetricsServer { return c.mx }

func (c specConn) ActiveContext() string { return c.name }
func (specConn) ConnectionOK() bool      { return true }

func promConnFleet(t *testing.T, spec *client.MetricsSpec) *agenttest.Fleet {
	t.Helper()
	api := client.NewTestAPIClient()
	api.Config().SetMetricsSpec(spec)
	f := fleet.New(nil, fleet.Options{})
	_, err := f.Adopt(specConn{APIClient: api, name: "east", mx: client.NewMetricsServer(api)}, nil)
	require.NoError(t, err)
	t.Cleanup(f.Close)

	return &agenttest.Fleet{Fleet: f}
}

func TestPromToolsUseTheConnectionsMetricsSource(t *testing.T) {
	var instants, ranges atomic.Int32
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/prom/api/v1/query":
			instants.Add(1)
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"a"},"value":[1735689600,"1"]},{"metric":{"job":"b"},"value":[1735689600,"0"]}]}}`))
		case "/prom/api/v1/query_range":
			ranges.Add(1)
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"pod":"web-1"},"values":[[1735689600,"0.5"]]}]}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	require.NoError(t, os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600))

	f := promConnFleet(t, &client.MetricsSpec{
		Name: "p", Kind: client.PrometheusKind, URL: srv.URL, PathPrefix: "/prom", CAFile: ca, Matchers: `cluster="east"`,
	})
	reg := tools.New(&tools.Options{Fleet: f})
	call := func(name, args string) string {
		res := reg.Call(context.Background(), agent.ToolCall{ID: "x", Name: name, Args: json.RawMessage(args)})
		require.False(t, res.IsError, res.Text)
		return res.Text
	}

	// The range query honors the spec's CA, as the instant one does.
	scoped := `up{cluster=\"east\"}`
	assert.Contains(t, call("prom_query", `{"cluster":"east","query":"`+scoped+`","start":"1h"}`), `"pod": "web-1"`)
	assert.Equal(t, int32(1), ranges.Load())
	assert.Contains(t, call("prom_query", `{"cluster":"east","query":"`+scoped+`"}`), `"job": "a"`)

	// A query that names no cluster would tell the fleet's figure as east's.
	refused := call("prom_query", `{"cluster":"east","query":"sum(up)"}`)
	assert.Contains(t, refused, `up reads every cluster of the source: it must carry {cluster=\"east\"}`)
	assert.Equal(t, int32(1), instants.Load(), "the refused query is not sent")

	// Repeated calls share the connection's server and its cache.
	out := call("fleet_metrics", `{}`)
	call("fleet_metrics", `{}`)
	assert.Contains(t, out, `"targetsTotal": 2`)
	assert.Equal(t, int32(1), instants.Load(), "the later calls are served from the connection's cache")
}

func TestFleetMetricsReportsQueryFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", http.StatusUnauthorized)
	}))
	defer srv.Close()

	f := promConnFleet(t, &client.MetricsSpec{Name: "p", Kind: client.PrometheusKind, URL: srv.URL, Matchers: `cluster="east"`})
	reg := tools.New(&tools.Options{Fleet: f})
	res := reg.Call(context.Background(), agent.ToolCall{ID: "x", Name: "fleet_metrics", Args: json.RawMessage(`{}`)})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, `"error"`)
	assert.Contains(t, res.Text, "401")
}

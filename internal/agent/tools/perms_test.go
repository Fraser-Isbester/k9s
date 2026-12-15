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

func TestCheckPermissionsRegisteredInSpecs(t *testing.T) {
	reg := tools.New(&tools.Options{Fleet: agenttest.NewFleet("east")})
	names := make(map[string]bool)
	for _, s := range reg.Specs() {
		names[s.Name] = true
	}
	assert.True(t, names["check_permissions"], "check_permissions must be registered in read tools")
}

func TestCheckPermissionsToolTelemetryProfile(t *testing.T) {
	f := agenttest.NewFleetWith([]string{"east", "west"})
	reg := tools.New(&tools.Options{
		Fleet: f,
		PromClient: func(sess *fleet.Session) (*prom.Client, error) {
			if sess.Context() == "west" {
				return nil, errors.New("prometheus not configured")
			}
			return prom.New(fakePromDoer{fn: func(path string, _ url.Values) ([]byte, error) {
				assert.Equal(t, "api/v1/query", path)
				return []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"job":"api"},"value":[1735689600,"1"]}]}}`), nil
			}}, 5*time.Second), nil
		},
	})

	// Default clusters (all) + telemetry profile.
	res := reg.Call(context.Background(), agent.ToolCall{
		ID:   "p1",
		Name: "check_permissions",
		Args: json.RawMessage(`{"profile":"telemetry"}`),
	})
	require.False(t, res.IsError, res.Text)

	var got struct {
		Summary string            `json:"summary"`
		Profile fleet.PermProfile `json:"profile"`
		Total   int               `json:"total"`
		Groups  []fleet.PermGroup `json:"groups"`
	}
	require.NoError(t, json.Unmarshal([]byte(res.Text), &got))
	assert.Equal(t, fleet.PermProfileTelemetry, got.Profile)
	assert.Equal(t, 2, got.Total)
	assert.Contains(t, got.Summary, "1/2 clusters: FULL")
	assert.Contains(t, got.Summary, "1/2 clusters: NONE (missing: telemetry/promql)")
	assert.Len(t, got.Groups, 2)
}

func TestCheckPermissionsToolClusterSubsetAndValidation(t *testing.T) {
	f := agenttest.NewFleetWith([]string{"east", "west"})
	reg := tools.New(&tools.Options{
		Fleet: f,
		PromClient: func(_ *fleet.Session) (*prom.Client, error) {
			return prom.New(fakePromDoer{fn: func(_ string, _ url.Values) ([]byte, error) {
				return []byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`), nil
			}}, 5*time.Second), nil
		},
	})

	// Subset of clusters.
	res := reg.Call(context.Background(), agent.ToolCall{
		ID:   "p2",
		Name: "check_permissions",
		Args: json.RawMessage(`{"clusters":["east"],"namespace":"default","profile":"telemetry"}`),
	})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, `"total": 1`)
	assert.Contains(t, res.Text, `"namespace": "default"`)

	// Invalid profile rejected by schema.
	bad := reg.Call(context.Background(), agent.ToolCall{
		ID:   "p3",
		Name: "check_permissions",
		Args: json.RawMessage(`{"profile":"bogus"}`),
	})
	assert.True(t, bad.IsError)
}

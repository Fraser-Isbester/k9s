// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/agent"
	"github.com/derailed/k9s/internal/agent/agenttest"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func TestGPUToolsRegisteredInSpecs(t *testing.T) {
	reg := tools.New(&tools.Options{Fleet: agenttest.NewFleet("east")})
	byName := make(map[string]agent.ToolSpec)
	for _, s := range reg.Specs() {
		byName[s.Name] = s
	}
	gpuSpec, ok := byName["gpu_summary"]
	require.True(t, ok, "gpu_summary must be registered")
	assert.False(t, gpuSpec.Mutating)

	infSpec, ok := byName["inference_metrics"]
	require.True(t, ok, "inference_metrics must be registered")
	assert.False(t, infSpec.Mutating)
}

func TestInferenceMetricsExplicitEngineAndFilters(t *testing.T) {
	f := agenttest.NewFleet("east")
	var (
		mx      sync.Mutex
		queries []string
	)
	reg := tools.New(&tools.Options{
		Fleet: f,
		PromClient: func(_ *fleet.Session) (*prom.Client, error) {
			return prom.New(fakePromDoer{fn: func(path string, params url.Values) ([]byte, error) {
				assert.Equal(t, "api/v1/query", path)
				q := params.Get("query")
				mx.Lock()
				queries = append(queries, q)
				mx.Unlock()
				if strings.Contains(q, "vllm:gpu_cache_usage_perc") {
					return []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"namespace":"ml","model_name":"llama-3-70b","pod":"vllm-0"},"value":[1735689600,"0.82"]}]}}`), nil
				}
				return []byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`), nil
			}}, 5*time.Second), nil
		},
	})

	res := reg.Call(context.Background(), agent.ToolCall{
		ID:   "inf-1",
		Name: "inference_metrics",
		Args: json.RawMessage(`{"cluster":"east","engine":"vllm","namespace":"ml","model":"llama-3-70b"}`),
	})
	require.False(t, res.IsError, res.Text)

	var got []struct {
		Cluster string `json:"cluster"`
		Engines []struct {
			Engine  string `json:"engine"`
			Metrics []struct {
				Name   string `json:"name"`
				Unit   string `json:"unit"`
				Expr   string `json:"expr"`
				Series []struct {
					Labels map[string]string `json:"labels"`
					Value  *float64          `json:"value"`
				} `json:"series"`
			} `json:"metrics"`
		} `json:"engines"`
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(res.Text), &got))
	require.Len(t, got, 1)
	assert.Equal(t, "east", got[0].Cluster)
	assert.Empty(t, got[0].Error)
	require.Len(t, got[0].Engines, 1)
	assert.Equal(t, "vllm", got[0].Engines[0].Engine)
	require.Len(t, got[0].Engines[0].Metrics, len(prom.VLLMPack().Metrics))

	kv := got[0].Engines[0].Metrics[0]
	assert.Equal(t, "kv_cache_usage", kv.Name)
	assert.Equal(t, "ratio", kv.Unit)
	require.Len(t, kv.Series, 1)
	require.NotNil(t, kv.Series[0].Value)
	assert.InDelta(t, 0.82, *kv.Series[0].Value, 1e-9)

	for _, q := range queries {
		assert.Contains(t, q, `namespace="ml"`)
		assert.Contains(t, q, `model_name="llama-3-70b"`)
	}
}

func TestInferenceMetricsAutoDetectAndFanOut(t *testing.T) {
	f := agenttest.NewFleetWith([]string{"east", "west", "down"}, agenttest.Unreachable("down"))
	reg := tools.New(&tools.Options{
		Fleet: f,
		PromClient: func(sess *fleet.Session) (*prom.Client, error) {
			if sess.Context() == "west" {
				return nil, errors.New("prometheus not configured")
			}
			return prom.New(fakePromDoer{fn: func(_ string, params url.Values) ([]byte, error) {
				q := params.Get("query")
				if strings.Contains(q, "sglang:token_usage") {
					return []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"namespace":"ai","model_name":"deepseek-r1"},"value":[1735689600,"0.65"]}]}}`), nil
				}
				return []byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`), nil
			}}, 5*time.Second), nil
		},
	})

	res := reg.Call(context.Background(), agent.ToolCall{
		ID:   "inf-2",
		Name: "inference_metrics",
		Args: json.RawMessage(`{"clusters":["*"],"engine":"auto"}`),
	})
	require.False(t, res.IsError, res.Text)

	var got []struct {
		Cluster string `json:"cluster"`
		Engines []struct {
			Engine string `json:"engine"`
		} `json:"engines"`
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(res.Text), &got))
	require.Len(t, got, 3)

	assert.Equal(t, "down", got[0].Cluster)
	assert.Contains(t, got[0].Error, "offline")

	assert.Equal(t, "east", got[1].Cluster)
	assert.Empty(t, got[1].Error)
	require.Len(t, got[1].Engines, 1, "auto should return only the active engine")
	assert.Equal(t, "sglang", got[1].Engines[0].Engine)

	assert.Equal(t, "west", got[2].Cluster)
	assert.Contains(t, got[2].Error, "prometheus not configured")
}

func TestInferenceMetricsHonorsClusterScopeAndRejectsStale(t *testing.T) {
	var (
		failNow atomic.Bool
		mx      sync.Mutex
		seen    []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failNow.Load() {
			http.Error(w, "upstream down", http.StatusServiceUnavailable)
			return
		}
		q := r.URL.Query().Get("query")
		mx.Lock()
		seen = append(seen, q)
		mx.Unlock()
		if strings.Contains(q, "nv_trt_llm_kv_cache_utilization") {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"cluster":"east","model":"llama3"},"value":[1735689600,"0.44"]}]}}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
	}))
	defer srv.Close()

	f := promConnFleet(t, &client.MetricsSpec{
		Name:       "shared-prom",
		Kind:       client.PrometheusKind,
		URL:        srv.URL,
		Matchers:   `cluster="east"`,
		TTL:        200 * time.Millisecond,
		StaleAfter: 5 * time.Second,
	})
	reg := tools.New(&tools.Options{Fleet: f})

	// Fresh call succeeds and scopes every query with cluster="east".
	res := reg.Call(context.Background(), agent.ToolCall{
		ID:   "inf-3",
		Name: "inference_metrics",
		Args: json.RawMessage(`{"cluster":"east","engine":"trtllm","model":"llama3"}`),
	})
	require.False(t, res.IsError, res.Text)
	assert.Contains(t, res.Text, `"value": 0.44`)

	mx.Lock()
	require.NotEmpty(t, seen)
	for _, q := range seen {
		require.NoError(t, prom.Scoped(q, `cluster="east"`), "every query must carry cluster scope: %s", q)
		assert.Contains(t, q, `model="llama3"`)
	}
	mx.Unlock()

	// Wait past TTL and make the backend fail so QueryBatch serves a stale cached answer.
	time.Sleep(250 * time.Millisecond)
	failNow.Store(true)

	staleRes := reg.Call(context.Background(), agent.ToolCall{
		ID:   "inf-4",
		Name: "inference_metrics",
		Args: json.RawMessage(`{"cluster":"east","engine":"trtllm","model":"llama3"}`),
	})
	require.False(t, staleRes.IsError, staleRes.Text)
	assert.Contains(t, staleRes.Text, "stale metrics rejected")
	assert.NotContains(t, staleRes.Text, `"value": 0.44`, "stale values must not be returned")
}

func TestGPUSummaryClusterAndIssues(t *testing.T) {
	// Fake cluster with a GPU node carrying NVL72 clique topology labels and a Running GPU pod.
	e := setup(t, nil, []string{"east", "down"}, "down")

	node := fakecluster.NewObject("v1", "Node", "", "gpu-node-1")
	node.SetLabels(map[string]string{
		"nvidia.com/gpu.clique":            "nvl72-a",
		"nvidia.com/gpu.product":           "NVIDIA-H100-80GB-HBM3",
		"node.kubernetes.io/instance-type": "a3-highgpu-8g",
	})
	_ = unstructured.SetNestedMap(node.Object, map[string]any{
		"nvidia.com/gpu": "4",
	}, "status", "allocatable")
	e.cl["east"].Add(node)

	pod := fakecluster.Pod("ml", "train-0")
	_ = unstructured.SetNestedField(pod.Object, "gpu-node-1", "spec", "nodeName")
	_ = unstructured.SetNestedField(pod.Object, "Running", "status", "phase")
	_ = unstructured.SetNestedSlice(pod.Object, []any{
		map[string]any{
			"name":  "trainer",
			"image": "pytorch:latest",
			"resources": map[string]any{
				"requests": map[string]any{"nvidia.com/gpu": "2"},
				"limits":   map[string]any{"nvidia.com/gpu": "2"},
			},
		},
	}, "spec", "containers")
	e.cl["east"].Add(pod)

	res := e.call("gpu_summary", map[string]any{"clusters": []string{"*"}})
	require.False(t, res.IsError, res.Text)

	var got []struct {
		Cluster   string `json:"cluster"`
		Total     int    `json:"total"`
		Allocated int    `json:"allocated"`
		Domains   []struct {
			Domain string `json:"domain"`
			Kind   string `json:"kind"`
			ID     string `json:"id"`
			Total  int    `json:"total"`
		} `json:"domains"`
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal([]byte(res.Text), &got))
	require.Len(t, got, 2)

	assert.Equal(t, "down", got[0].Cluster)
	assert.Contains(t, got[0].Error, "offline")

	assert.Equal(t, "east", got[1].Cluster)
	assert.Empty(t, got[1].Error)
	assert.Equal(t, 4, got[1].Total)
	assert.Equal(t, 2, got[1].Allocated)
	require.Len(t, got[1].Domains, 1)
	assert.Equal(t, "clique:nvl72-a", got[1].Domains[0].Domain)
	assert.Equal(t, "clique", got[1].Domains[0].Kind)
	assert.Equal(t, "nvl72-a", got[1].Domains[0].ID)
	assert.Equal(t, 4, got[1].Domains[0].Total)
}

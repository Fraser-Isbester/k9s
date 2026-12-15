// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom_test

import (
	"testing"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestInferencePacksBuiltIn(t *testing.T) {
	packs := prom.InferencePacks()
	require.Len(t, packs, 3)

	expected := map[string]struct {
		modelLabel string
		metrics    []string
	}{
		prom.EngineVLLM: {
			modelLabel: "model_name",
			metrics:    []string{"kv_cache_usage", "waiting_queue", "preemptions_rate", "ttft_p99", "tpot_p99", "generation_tokens_per_sec"},
		},
		prom.EngineSGLang: {
			modelLabel: "model_name",
			metrics:    []string{"kv_cache_usage", "waiting_queue", "ttft_p99", "itl_p99", "generation_throughput"},
		},
		prom.EngineTRTLLM: {
			modelLabel: "model",
			metrics:    []string{"kv_cache_usage", "waiting_queue", "ttft_p99", "itl_p99"},
		},
	}

	for _, p := range packs {
		exp, ok := expected[p.Engine]
		require.True(t, ok, "unexpected engine %q", p.Engine)
		assert.Equal(t, exp.modelLabel, p.ModelLabel)

		gotNames := make([]string, 0, len(p.Metrics))
		for _, m := range p.Metrics {
			gotNames = append(gotNames, m.Name)
			assert.NotEmpty(t, m.Unit, p.Engine+"/"+m.Name)
			assert.NotEmpty(t, m.Expr, p.Engine+"/"+m.Name)
			assert.Contains(t, []string{prom.QueryKindInstant, prom.QueryKindRange}, m.Kind, p.Engine+"/"+m.Name)
		}
		assert.Equal(t, exp.metrics, gotNames)

		looked, ok := prom.InferencePackByEngine(p.Engine)
		require.True(t, ok)
		assert.Equal(t, p, looked)
	}

	_, ok := prom.InferencePackByEngine("VLLM")
	assert.True(t, ok, "lookup should be case-insensitive")

	_, ok = prom.InferencePackByEngine("unknown")
	assert.False(t, ok)
}

func TestScopeInferencePacksPassScopedCheck(t *testing.T) {
	const scope = `cluster="east", location="us-central1"`

	for _, p := range prom.InferencePacks() {
		t.Run(p.Engine, func(t *testing.T) {
			scoped, err := p.ScopedMetrics(scope)
			require.NoError(t, err)
			require.Len(t, scoped, len(p.Metrics))

			for _, m := range scoped {
				require.NoError(t, prom.Scoped(m.Expr, scope), "metric %s: %s", m.Name, m.Expr)
				assert.Contains(t, m.Expr, `cluster="east"`)
				assert.Contains(t, m.Expr, `location="us-central1"`)
			}
		})
	}
}

func TestScope(t *testing.T) {
	const scope = `cluster="east",location="us"`

	uu := map[string]struct {
		expr     string
		matchers string
		want     string
		wantErr  bool
	}{
		"empty-matchers": {
			expr:     "vllm:gpu_cache_usage_perc",
			matchers: "",
			want:     "vllm:gpu_cache_usage_perc",
		},
		"bare-metric": {
			expr:     "vllm:gpu_cache_usage_perc",
			matchers: scope,
			want:     `vllm:gpu_cache_usage_perc{cluster="east",location="us"}`,
		},
		"existing-selector": {
			expr:     `vllm:gpu_cache_usage_perc{namespace="ml"}`,
			matchers: scope,
			want:     `vllm:gpu_cache_usage_perc{namespace="ml",cluster="east",location="us"}`,
		},
		"empty-selector": {
			expr:     `vllm:gpu_cache_usage_perc{}`,
			matchers: scope,
			want:     `vllm:gpu_cache_usage_perc{cluster="east",location="us"}`,
		},
		"rate-and-histogram": {
			expr:     `histogram_quantile(0.99, sum by (le, model_name) (rate(vllm:time_to_first_token_seconds_bucket[5m])))`,
			matchers: scope,
			want:     `histogram_quantile(0.99, sum by (le, model_name) (rate(vllm:time_to_first_token_seconds_bucket{cluster="east",location="us"}[5m])))`,
		},
		"binary-expr": {
			expr:     `sum(vllm:num_requests_waiting) / sum(vllm:num_requests_running)`,
			matchers: scope,
			want:     `sum(vllm:num_requests_waiting{cluster="east",location="us"}) / sum(vllm:num_requests_running{cluster="east",location="us"})`,
		},
		"nameless-selector": {
			expr:     `{__name__="sglang:token_usage"}`,
			matchers: scope,
			want:     `{__name__="sglang:token_usage",cluster="east",location="us"}`,
		},
		"invalid-matchers": {
			expr:     "up",
			matchers: `cluster=unquoted`,
			wantErr:  true,
		},
		"unterminated-selector": {
			expr:     `up{job="a"`,
			matchers: scope,
			wantErr:  true,
		},
	}

	for name, tc := range uu {
		t.Run(name, func(t *testing.T) {
			got, err := prom.Scope(tc.expr, tc.matchers)
			if tc.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
			if tc.matchers != "" {
				require.NoError(t, prom.Scoped(got, tc.matchers))
			}
		})
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom

import (
	"errors"
	"strings"
)

// Supported inference engine pack identifiers.
const (
	EngineVLLM   = "vllm"
	EngineSGLang = "sglang"
	EngineTRTLLM = "trtllm"
)

// Query kinds for MetricQuery.
const (
	QueryKindInstant = "instant"
	QueryKindRange   = "range"
)

const (
	metricKVCacheUsage = "kv_cache_usage"
	metricWaitingQueue = "waiting_queue"
	metricTTFTP99      = "ttft_p99"
	unitRatio          = "ratio"
	unitRequests       = "requests"
	kwBy               = "by"
	kwWithout          = "without"
)

// MetricQuery is one declarative PromQL query inside an InferencePack.
type MetricQuery struct {
	Name string
	Unit string
	Expr string
	Kind string // "instant" or "range"
}

// InferencePack is a declarative set of telemetry queries for an LLM inference engine.
type InferencePack struct {
	Engine     string
	ModelLabel string
	Metrics    []MetricQuery
}

// VLLMPack returns the built-in telemetry pack for vLLM.
func VLLMPack() InferencePack {
	return InferencePack{
		Engine:     EngineVLLM,
		ModelLabel: "model_name",
		Metrics: []MetricQuery{
			{
				Name: metricKVCacheUsage,
				Unit: unitRatio,
				Expr: "vllm:gpu_cache_usage_perc",
				Kind: QueryKindInstant,
			},
			{
				Name: metricWaitingQueue,
				Unit: unitRequests,
				Expr: "vllm:num_requests_waiting",
				Kind: QueryKindInstant,
			},
			{
				Name: "preemptions_rate",
				Unit: "1/s",
				Expr: "rate(vllm:num_preemptions_total[5m])",
				Kind: QueryKindInstant,
			},
			{
				Name: metricTTFTP99,
				Unit: "s",
				Expr: "histogram_quantile(0.99, sum by (le, namespace, model_name) (rate(vllm:time_to_first_token_seconds_bucket[5m])))",
				Kind: QueryKindInstant,
			},
			{
				Name: "tpot_p99",
				Unit: "s",
				Expr: "histogram_quantile(0.99, sum by (le, namespace, model_name) (rate(vllm:time_per_output_token_seconds_bucket[5m])))",
				Kind: QueryKindInstant,
			},
			{
				Name: "generation_tokens_per_sec",
				Unit: "tokens/s",
				Expr: "sum by (namespace, model_name) (rate(vllm:generation_tokens_total[5m]))",
				Kind: QueryKindInstant,
			},
		},
	}
}

// SGLangPack returns the built-in telemetry pack for SGLang.
func SGLangPack() InferencePack {
	return InferencePack{
		Engine:     EngineSGLang,
		ModelLabel: "model_name",
		Metrics: []MetricQuery{
			{
				Name: metricKVCacheUsage,
				Unit: unitRatio,
				Expr: "sglang:token_usage",
				Kind: QueryKindInstant,
			},
			{
				Name: metricWaitingQueue,
				Unit: unitRequests,
				Expr: "sglang:num_queue_reqs",
				Kind: QueryKindInstant,
			},
			{
				Name: metricTTFTP99,
				Unit: "s",
				Expr: "histogram_quantile(0.99, sum by (le, namespace, model_name) (rate(sglang:time_to_first_token_seconds_bucket[5m])))",
				Kind: QueryKindInstant,
			},
			{
				Name: "itl_p99",
				Unit: "s",
				Expr: "histogram_quantile(0.99, sum by (le, namespace, model_name) (rate(sglang:inter_token_latency_seconds_bucket[5m])))",
				Kind: QueryKindInstant,
			},
			{
				Name: "generation_throughput",
				Unit: "tokens/s",
				Expr: "sglang:gen_throughput",
				Kind: QueryKindInstant,
			},
		},
	}
}

// TRTLLMPack returns the built-in telemetry pack for TensorRT-LLM.
func TRTLLMPack() InferencePack {
	return InferencePack{
		Engine:     EngineTRTLLM,
		ModelLabel: "model",
		Metrics: []MetricQuery{
			{
				Name: metricKVCacheUsage,
				Unit: unitRatio,
				Expr: "nv_trt_llm_kv_cache_utilization",
				Kind: QueryKindInstant,
			},
			{
				Name: metricWaitingQueue,
				Unit: unitRequests,
				Expr: "nv_trt_llm_request_queue_size",
				Kind: QueryKindInstant,
			},
			{
				Name: metricTTFTP99,
				Unit: "s",
				Expr: "histogram_quantile(0.99, sum by (le, namespace, model) (rate(nv_trt_llm_time_to_first_token_seconds_bucket[5m])))",
				Kind: QueryKindInstant,
			},
			{
				Name: "itl_p99",
				Unit: "s",
				Expr: "histogram_quantile(0.99, sum by (le, namespace, model) (rate(nv_trt_llm_inter_token_latency_seconds_bucket[5m])))",
				Kind: QueryKindInstant,
			},
		},
	}
}

// InferencePacks returns all built-in inference telemetry packs.
func InferencePacks() []InferencePack {
	return []InferencePack{VLLMPack(), SGLangPack(), TRTLLMPack()}
}

// InferencePackByEngine returns the built-in pack for engine (case-insensitive).
func InferencePackByEngine(engine string) (InferencePack, bool) {
	switch strings.ToLower(strings.TrimSpace(engine)) {
	case EngineVLLM:
		return VLLMPack(), true
	case EngineSGLang:
		return SGLangPack(), true
	case EngineTRTLLM:
		return TRTLLMPack(), true
	default:
		return InferencePack{}, false
	}
}

// ScopedMetrics returns a copy of the pack's queries with matchers injected into
// every vector selector so shared Prometheus / GMP sources stay cluster-isolated.
func (p InferencePack) ScopedMetrics(matchers string) ([]MetricQuery, error) {
	out := make([]MetricQuery, len(p.Metrics))
	for i, m := range p.Metrics {
		expr, err := Scope(m.Expr, matchers)
		if err != nil {
			return nil, err
		}
		m.Expr = expr
		out[i] = m
	}

	return out, nil
}

// Scope injects matchers (a comma-separated list of PromQL label matchers
// without braces) into every vector selector in expr so shared Prometheus or
// GMP sources remain strictly cluster-isolated. Empty matchers returns expr
// unchanged.
func Scope(expr, matchers string) (string, error) {
	m := strings.TrimSpace(matchers)
	if m == "" {
		return expr, nil
	}
	if _, err := parseMatchers(m); err != nil {
		return "", err
	}

	rw := scopeRewriter{q: expr, matchers: m}
	if err := rw.run(); err != nil {
		return "", err
	}

	return rw.out.String(), nil
}

type scopeRewriter struct {
	q        string
	i        int
	matchers string
	out      strings.Builder
	operand  bool
	cmp      bool
	labels   bool
}

func (s *scopeRewriter) run() error {
	for {
		s.copySpace()
		if s.i >= len(s.q) {
			return nil
		}
		c := s.q[s.i]
		if !isWordChar(c, true) {
			s.labels = false
		}
		switch {
		case c == '"' || c == '\'' || c == '`':
			n, err := stringLen(s.q[s.i:])
			if err != nil {
				return err
			}
			s.out.WriteString(s.q[s.i : s.i+n])
			s.i += n
			s.operand, s.cmp = true, false
		case c == '[':
			n := strings.IndexByte(s.q[s.i:], ']')
			if n < 0 {
				return errors.New("unterminated range")
			}
			s.out.WriteString(s.q[s.i : s.i+n+1])
			s.i += n + 1
			s.operand, s.cmp = true, false
		case c == '{':
			if err := s.rewriteSelector(); err != nil {
				return err
			}
		case isWordChar(c, true):
			if err := s.rewriteWord(); err != nil {
				return err
			}
		case c >= '0' && c <= '9' || c == '.':
			start := s.i
			for s.i < len(s.q) && (isWordChar(s.q[s.i], false) || s.q[s.i] == '.') {
				s.i++
			}
			s.out.WriteString(s.q[start:s.i])
			s.operand, s.cmp = true, false
		default:
			s.out.WriteByte(c)
			s.i++
			s.operand = c == ')'
			s.cmp = c == '=' || c == '<' || c == '>'
		}
	}
}

func (s *scopeRewriter) copySpace() {
	start := s.i
	for s.i < len(s.q) {
		switch c := s.q[s.i]; {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			s.i++
		case c == '#':
			n := strings.IndexByte(s.q[s.i:], '\n')
			if n < 0 {
				s.i = len(s.q)
			} else {
				s.i += n
			}
		default:
			s.out.WriteString(s.q[start:s.i])
			return
		}
	}
	s.out.WriteString(s.q[start:s.i])
}

func (s *scopeRewriter) peek() (ch byte, pos int) {
	j := s.i
	for j < len(s.q) {
		switch c := s.q[j]; {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			j++
		case c == '#':
			n := strings.IndexByte(s.q[j:], '\n')
			if n < 0 {
				return 0, len(s.q)
			}
			j += n
		default:
			return c, j
		}
	}

	return 0, j
}

func (s *scopeRewriter) aggregatesAt(pos int) bool {
	rest := strings.ToLower(s.q[pos:])
	for _, kw := range []string{kwBy, kwWithout} {
		if strings.HasPrefix(rest, kw) && strings.HasPrefix(strings.TrimLeft(rest[len(kw):], " \t\n\r"), "(") {
			return true
		}
	}

	return false
}

func (s *scopeRewriter) rewriteWord() error {
	start := s.i
	for s.i < len(s.q) && (isWordChar(s.q[s.i], false) || s.q[s.i] == '.') {
		s.i++
	}
	w := s.q[start:s.i]
	lw := strings.ToLower(w)
	next, nextIdx := s.peek()
	wasLabels := s.labels
	s.labels = false

	switch lw {
	case "inf", "nan":
		if next != '{' {
			s.out.WriteString(w)
			s.operand, s.cmp = true, false
			return nil
		}
	case kwBy, kwWithout, "on", "ignoring", "group_left", "group_right":
		if next == '(' {
			s.out.WriteString(w)
			s.copySpace()
			n := strings.IndexByte(s.q[s.i:], ')')
			if n < 0 {
				return errors.New("unterminated label list")
			}
			s.out.WriteString(s.q[s.i : s.i+n+1])
			s.i += n + 1
			s.operand, s.cmp, s.labels = false, false, true
			return nil
		}
		if wasLabels && strings.HasPrefix(lw, "group_") && next != '{' {
			s.out.WriteString(w)
			return nil
		}
	case "and", "or", "unless", "atan2", "offset":
		if s.operand && next != '{' {
			s.out.WriteString(w)
			s.operand, s.cmp = false, false
			return nil
		}
	case "bool":
		if s.cmp && next != '{' {
			s.out.WriteString(w)
			s.cmp = false
			return nil
		}
	}

	switch {
	case next == '(':
		s.out.WriteString(w)
		s.operand, s.cmp = false, false
		return nil
	case next == '{':
		s.out.WriteString(w)
		s.copySpace()
		return s.rewriteSelector()
	case s.aggregatesAt(nextIdx):
		s.out.WriteString(w)
		s.operand, s.cmp = false, false
		return nil
	}

	// Bare metric selector: attach {matchers}.
	s.out.WriteString(w)
	s.out.WriteByte('{')
	s.out.WriteString(s.matchers)
	s.out.WriteByte('}')
	s.operand, s.cmp = true, false

	return nil
}

func (s *scopeRewriter) rewriteSelector() error {
	end, err := blockLen(s.q[s.i:])
	if err != nil {
		return err
	}
	block := strings.TrimSpace(s.q[s.i+1 : s.i+end-1])
	s.i += end
	s.operand, s.cmp = true, false

	s.out.WriteByte('{')
	if block != "" {
		block = strings.TrimRight(block, ", \t\n\r")
		if block != "" {
			s.out.WriteString(block)
			s.out.WriteByte(',')
		}
	}
	s.out.WriteString(s.matchers)
	s.out.WriteByte('}')

	return nil
}

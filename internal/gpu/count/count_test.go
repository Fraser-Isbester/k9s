// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package count_test

import (
	"testing"

	"github.com/derailed/k9s/internal/gpu/count"
	"github.com/stretchr/testify/assert"
)

var res = count.ResourceNames(map[string]string{
	"nvidia": "nvidia.com/gpu",
	"shared": "nvidia.com/gpu.shared",
	"amd":    "amd.com/gpu",
	"again":  "amd.com/gpu",
})

func TestResourceNames(t *testing.T) {
	assert.Equal(t, []string{"amd.com/gpu", "nvidia.com/gpu", "nvidia.com/gpu.shared"}, res)
	assert.Empty(t, count.ResourceNames(nil))
}

func TestWhole(t *testing.T) {
	uu := map[string]struct {
		v any
		e int
	}{
		"string":      {"4", 4},
		"padded":      {" 4 ", 4},
		"int64":       {int64(3), 3},
		"float64":     {float64(2), 2},
		"int":         {5, 5},
		"quantity":    {"2k", 2000},
		"fraction":    {"500m", 0},
		"whole milli": {"2000m", 2},
		"junk":        {"lots", 0},
		"blank":       {"", 0},
		"nil":         {nil, 0},
		"bool":        {true, 0},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.e, count.Whole(u.v))
		})
	}
}

func TestAllocatable(t *testing.T) {
	node := func(alloc any) map[string]any {
		return map[string]any{"status": map[string]any{"allocatable": alloc}}
	}
	uu := map[string]struct {
		node map[string]any
		e    int
	}{
		"string":         {node(map[string]any{"nvidia.com/gpu": "4"}), 4},
		"int64":          {node(map[string]any{"nvidia.com/gpu": int64(4)}), 4},
		"float64":        {node(map[string]any{"nvidia.com/gpu": float64(4)}), 4},
		"vendors add":    {node(map[string]any{"nvidia.com/gpu": "4", "amd.com/gpu": "2", "nvidia.com/gpu.shared": "8"}), 14},
		"other ignored":  {node(map[string]any{"cpu": "64", "memory": "1Gi"}), 0},
		"no GPUs":        {node(map[string]any{}), 0},
		"no allocatable": {map[string]any{"status": map[string]any{}}, 0},
		"no status":      {map[string]any{}, 0},
		"wrong shape":    {node("many"), 0},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.e, count.Allocatable(u.node, res))
		})
	}
}

func TestRequested(t *testing.T) {
	ctr := func(reqs, lims map[string]any) map[string]any {
		r := map[string]any{}
		if reqs != nil {
			r["requests"] = reqs
		}
		if lims != nil {
			r["limits"] = lims
		}

		return map[string]any{"name": "c", "resources": r}
	}
	pod := func(containers, inits []any) map[string]any {
		return map[string]any{"spec": map[string]any{"containers": containers, "initContainers": inits}}
	}
	gpu := func(n any) map[string]any { return map[string]any{"nvidia.com/gpu": n} }

	uu := map[string]struct {
		pod map[string]any
		e   int
	}{
		"request":               {pod([]any{ctr(gpu("2"), nil)}, nil), 2},
		"limit only":            {pod([]any{ctr(nil, gpu("2"))}, nil), 2},
		"request beats limit":   {pod([]any{ctr(gpu("1"), gpu("4"))}, nil), 1},
		"explicit zero request": {pod([]any{ctr(gpu("0"), gpu("4"))}, nil), 0},
		"containers add":        {pod([]any{ctr(gpu("1"), nil), ctr(gpu(int64(2)), nil)}, nil), 3},
		"vendors add":           {pod([]any{ctr(map[string]any{"nvidia.com/gpu": "1", "amd.com/gpu": float64(1)}, nil)}, nil), 2},
		"init is the largest":   {pod([]any{ctr(gpu("1"), nil)}, []any{ctr(gpu("2"), nil), ctr(gpu("3"), nil)}), 3},
		"init is not summed":    {pod([]any{ctr(gpu("4"), nil)}, []any{ctr(gpu("2"), nil), ctr(gpu("2"), nil)}), 4},
		"other resources":       {pod([]any{ctr(map[string]any{"cpu": "4"}, nil)}, nil), 0},
		"malformed container":   {pod([]any{"c"}, nil), 0},
		"no spec":               {map[string]any{}, 0},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.e, count.Requested(u.pod, res))
		})
	}
}

func TestIndex(t *testing.T) {
	uu := map[string]struct {
		nodes []string
		name  string
		e     string
	}{
		"exact":                  {[]string{"n1", "n2"}, "n1", "n1"},
		"exact FQDN":             {[]string{"n1.dc.example"}, "n1.dc.example", "n1.dc.example"},
		"short for FQDN":         {[]string{"n1.dc.example", "n2.dc.example"}, "n1", "n1.dc.example"},
		"partial domain":         {[]string{"n1.dc.example"}, "n1.dc", "n1.dc.example"},
		"not a plain prefix":     {[]string{"n1.dc.example", "n10.dc.example"}, "n1", "n1.dc.example"},
		"longer one":             {[]string{"n1.dc.example", "n10.dc.example"}, "n10", "n10.dc.example"},
		"no dot, no match":       {[]string{"n10"}, "n1", ""},
		"unknown":                {[]string{"n1"}, "nope", ""},
		"blank":                  {[]string{"n1"}, "", ""},
		"ambiguous short name":   {[]string{"n1.a.example", "n1.b.example"}, "n1", ""},
		"ambiguous in any order": {[]string{"n1.b.example", "n1.a.example"}, "n1", ""},
		"ambiguous partial":      {[]string{"n1.dc.a", "n1.dc.b"}, "n1.dc", ""},
		"full names survive":     {[]string{"n1.a.example", "n1.b.example"}, "n1.b.example", "n1.b.example"},
		"unambiguous sibling":    {[]string{"n1.a.example", "n1.b.example"}, "n1.a", "n1.a.example"},
		"a node beats a prefix":  {[]string{"n1", "n1.dc.example"}, "n1", "n1"},
		"the FQDN stays":         {[]string{"n1", "n1.dc.example"}, "n1.dc.example", "n1.dc.example"},
		"duplicates":             {[]string{"n1.dc", "n1.dc"}, "n1", "n1.dc"},
		"leading dot":            {[]string{".n1"}, "", ""},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.e, count.NewIndex(u.nodes).Match(u.name))
		})
	}

	assert.Empty(t, (*count.Index)(nil).Match("n1"))
}

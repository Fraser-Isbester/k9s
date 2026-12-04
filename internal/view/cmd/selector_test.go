// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package cmd_test

import (
	"testing"

	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseContextSelector(t *testing.T) {
	uu := map[string]struct {
		in   string
		want cmd.ContextSelector
		err  string
	}{
		"one":          {in: "a", want: cmd.ContextSelector{Kind: cmd.SelectOne, Contexts: []string{"a"}}},
		"one_spaced":   {in: "  a ", want: cmd.ContextSelector{Kind: cmd.SelectOne, Contexts: []string{"a"}}},
		"one_quoted":   {in: `"a"`, want: cmd.ContextSelector{Kind: cmd.SelectOne, Contexts: []string{"a"}}},
		"list":         {in: "a,b,c", want: cmd.ContextSelector{Kind: cmd.SelectList, Contexts: []string{"a", "b", "c"}}},
		"list_spaced":  {in: " a , b ,c ", want: cmd.ContextSelector{Kind: cmd.SelectList, Contexts: []string{"a", "b", "c"}}},
		"list_quoted":  {in: `"a, b"`, want: cmd.ContextSelector{Kind: cmd.SelectList, Contexts: []string{"a", "b"}}},
		"trailing":     {in: "a,b,", want: cmd.ContextSelector{Kind: cmd.SelectList, Contexts: []string{"a", "b"}}},
		"leading":      {in: ",a,b", want: cmd.ContextSelector{Kind: cmd.SelectList, Contexts: []string{"a", "b"}}},
		"empty_items":  {in: "a,,b", want: cmd.ContextSelector{Kind: cmd.SelectList, Contexts: []string{"a", "b"}}},
		"dupes":        {in: "a,b,a", want: cmd.ContextSelector{Kind: cmd.SelectList, Contexts: []string{"a", "b"}}},
		"dupes_to_one": {in: "a,a,", want: cmd.ContextSelector{Kind: cmd.SelectOne, Contexts: []string{"a"}}},
		"all":          {in: "*", want: cmd.ContextSelector{Kind: cmd.SelectAll}},
		"fleet":        {in: "fleet:prod", want: cmd.ContextSelector{Kind: cmd.SelectFleet, Fleet: "prod"}},
		"fleet_quoted": {in: `"fleet:prod"`, want: cmd.ContextSelector{Kind: cmd.SelectFleet, Fleet: "prod"}},
		"blank":        {in: "", err: "no context"},
		"commas":       {in: " , ,", err: "no context"},
		"fleet_blank":  {in: "fleet:", err: "invalid fleet selector"},
		"fleet_list":   {in: "fleet:a,b", err: "invalid fleet selector"},
		"star_mixed":   {in: "a,*", err: "can't be combined"},
		"fleet_mixed":  {in: "a,fleet:b", err: "can't be combined"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			got, err := cmd.ParseContextSelector(u.in)
			if u.err != "" {
				require.ErrorContains(t, err, u.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, u.want, got)
		})
	}
}

func TestInterpreterContextSelector(t *testing.T) {
	one := func(c string) cmd.ContextSelector {
		return cmd.ContextSelector{Kind: cmd.SelectOne, Contexts: []string{c}}
	}
	list := func(cc ...string) cmd.ContextSelector {
		return cmd.ContextSelector{Kind: cmd.SelectList, Contexts: cc}
	}
	all := cmd.ContextSelector{Kind: cmd.SelectAll}
	named := cmd.ContextSelector{Kind: cmd.SelectFleet, Fleet: "prod"}

	uu := map[string]struct {
		line   string
		sel    cmd.ContextSelector
		ok     bool
		err    bool
		ns     string
		filter string
		lbls   string
	}{
		"none":                {line: "pods"},
		"pods_one":            {line: "pods @a", ok: true, sel: one("a")},
		"pods_list":           {line: "pods @a,b", ok: true, sel: list("a", "b")},
		"pods_list_spaced":    {line: "pods @a, b ,c", ok: true, sel: list("a", "b", "c")},
		"pods_list_comma_sep": {line: "pods @a ,b", ok: true, sel: list("a", "b")},
		"pods_all":            {line: "pods @*", ok: true, sel: all},
		"pods_fleet":          {line: "pods @fleet:prod", ok: true, sel: named},
		"pods_quoted":         {line: `pods @"a, b"`, ok: true, sel: list("a", "b")},
		"pods_trailing":       {line: "pods @a,b,", ok: true, sel: list("a", "b")},
		"pods_dupes":          {line: "pods @a,b,a", ok: true, sel: list("a", "b")},
		"pods_bad_fleet":      {line: "pods @fleet:", ok: true, err: true},
		"pods_bad_mix":        {line: "pods @a,*", ok: true, err: true},
		"pods_empty":          {line: "pods @"},
		"ns_before":           {line: "pods kube-system @a,b", ok: true, sel: list("a", "b"), ns: "kube-system"},
		"ns_after":            {line: "pods @a,b kube-system", ok: true, sel: list("a", "b"), ns: "kube-system"},
		"ns_list_spaced":      {line: "pods @a, b kube-system", ok: true, sel: list("a", "b"), ns: "kube-system"},
		"filter_before":       {line: "pods /fred @a,b", ok: true, sel: list("a", "b"), filter: "fred"},
		"filter_after":        {line: "pods @a,b /fred", ok: true, sel: list("a", "b"), filter: "fred"},
		"labels_quoted":       {line: "pods @a,b 'app=fred,env=blee'", ok: true, sel: list("a", "b"), lbls: "app=fred,env=blee"},
		"labels_flag":         {line: "pods @fleet:prod -l app=fred", ok: true, sel: named, lbls: "app=fred"},
		"everything": {
			line: "pods kube-system /fred -l app=fred @a,b",
			ok:   true, sel: list("a", "b"), ns: "kube-system", filter: "fred", lbls: "app=fred",
		},
		"ctx_one":        {line: "ctx a", ok: true, sel: one("a")},
		"ctx_list":       {line: "ctx a,b", ok: true, sel: list("a", "b")},
		"ctx_list_space": {line: "ctx a, b, c", ok: true, sel: list("a", "b", "c")},
		"ctx_all":        {line: "ctx *", ok: true, sel: all},
		"ctx_fleet":      {line: "ctx fleet:prod", ok: true, sel: named},
		"ctx_at":         {line: "ctx @a,b", ok: true, sel: list("a", "b")},
		"context_alias":  {line: "context a,b", ok: true, sel: list("a", "b")},
		"ctx_blank":      {line: "ctx"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			p := cmd.NewInterpreter(u.line)
			sel, ok, err := p.ContextSelector()
			assert.Equal(t, u.ok, ok)
			if u.err {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			if !u.ok {
				return
			}
			assert.Equal(t, u.sel, sel)
			ns, _ := p.NSArg()
			assert.Equal(t, u.ns, ns)
			f, _ := p.FilterArg()
			assert.Equal(t, u.filter, f)
			if u.lbls != "" {
				s, err := p.LabelsSelector()
				require.NoError(t, err)
				assert.Equal(t, u.lbls, s.String())
			}
		})
	}
}

func TestResetContextArg(t *testing.T) {
	p := cmd.NewInterpreter("pods kube-system @a,b")
	_, ok := p.HasContext()
	require.True(t, ok)

	p.ResetContextArg()

	_, ok = p.HasContext()
	assert.False(t, ok)
	ns, ok := p.NSArg()
	assert.True(t, ok)
	assert.Equal(t, "kube-system", ns)
}

func TestSuggestSubCommandContextList(t *testing.T) {
	ctxs := []string{"alpha", "beta", "fleet:prod"}

	uu := map[string]struct {
		cmd string
		e   []string
	}{
		"first":       {cmd: "pods @al", e: []string{"pha"}},
		"second":      {cmd: "pods @alpha,be", e: []string{"ta"}},
		"after_comma": {cmd: "ctx alpha,", e: []string{"alpha", "beta", "fleet:prod"}},
		"fleet":       {cmd: "ctx fl", e: []string{"eet:prod"}},
		"fleet_at":    {cmd: "pods @fleet:p", e: []string{"rod"}},
		"star":        {cmd: "pods @*"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.e, cmd.SuggestSubCommand(u.cmd, nil, ctxs))
		})
	}
}

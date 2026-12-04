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

		"add":             {in: "+a", want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Contexts: []string{"a"}}},
		"add_many":        {in: "+a,+b", want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Contexts: []string{"a", "b"}}},
		"add_spaced":      {in: " + a , +b ", want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Contexts: []string{"a", "b"}}},
		"add_dupes":       {in: "+a,+a", want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Contexts: []string{"a"}}},
		"remove":          {in: "-a", want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Remove: []string{"a"}}},
		"remove_many":     {in: "-a,-b", want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Remove: []string{"a", "b"}}},
		"both":            {in: "+a,-b", want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Contexts: []string{"a"}, Remove: []string{"b"}}},
		"both_reordered":  {in: "-b,+a,+c", want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Contexts: []string{"a", "c"}, Remove: []string{"b"}}},
		"trailing_signed": {in: "+a,", want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Contexts: []string{"a"}}},
		"dash_inside":     {in: "-prod-eu-1", want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Remove: []string{"prod-eu-1"}}},
		"sign_quoted_all": {in: `"+a,-b"`, want: cmd.ContextSelector{Kind: cmd.SelectList, Contexts: []string{"+a", "-b"}}},
		"quoted_plus":     {in: `"+odd"`, want: cmd.ContextSelector{Kind: cmd.SelectOne, Contexts: []string{"+odd"}}},
		"quoted_minus":    {in: `"-odd"`, want: cmd.ContextSelector{Kind: cmd.SelectOne, Contexts: []string{"-odd"}}},
		"quoted_caret":    {in: `"^odd"`, want: cmd.ContextSelector{Kind: cmd.SelectOne, Contexts: []string{"^odd"}}},
		"quoted_in_list":  {in: `"+odd",b`, want: cmd.ContextSelector{Kind: cmd.SelectList, Contexts: []string{"+odd", "b"}}},
		"sign_then_quote": {in: `+"odd"`, want: cmd.ContextSelector{Kind: cmd.SelectAdjust, Contexts: []string{"odd"}}},
		"primary":         {in: "^a", want: cmd.ContextSelector{Kind: cmd.SelectPrimary, Contexts: []string{"a"}}},
		"primary_spaced":  {in: " ^ a ", want: cmd.ContextSelector{Kind: cmd.SelectPrimary, Contexts: []string{"a"}}},
		"primary_dupes":   {in: "^a,^a", want: cmd.ContextSelector{Kind: cmd.SelectPrimary, Contexts: []string{"a"}}},

		"mixed_plain_after":  {in: "+a,b", err: "can't mix signed"},
		"mixed_plain_before": {in: "a,-b", err: "can't mix signed"},
		"mixed_quoted_plain": {in: `"odd",+a`, err: "can't mix signed"},
		"sign_only":          {in: "+", err: `no context given after "+"`},
		"sign_only_in_list":  {in: "+a,-", err: `no context given after "-"`},
		"add_and_remove":     {in: "+a,-a", err: "both added and removed"},
		"primary_two":        {in: "^a,^b", err: "single context"},
		"primary_with_add":   {in: "^a,+b", err: "can't be combined with + or -"},
		"signed_star":        {in: "+*", err: "can't be combined"},
		"signed_fleet":       {in: "-fleet:x", err: "can't be combined"},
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
	adjust := func(add, remove []string) cmd.ContextSelector {
		return cmd.ContextSelector{Kind: cmd.SelectAdjust, Contexts: add, Remove: remove}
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
		"pods_quoted_list":    {line: `pods @"a, b"`, ok: true, sel: list("a", "b")},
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
		"ctx_add":        {line: "ctx +a", ok: true, sel: adjust([]string{"a"}, nil)},
		"ctx_remove":     {line: "ctx -a", ok: true, sel: adjust(nil, []string{"a"})},
		"ctx_both":       {line: "ctx +a,-b", ok: true, sel: adjust([]string{"a"}, []string{"b"})},
		"ctx_both_space": {line: "ctx +a, -b", ok: true, sel: adjust([]string{"a"}, []string{"b"})},
		"ctx_primary":    {line: "ctx ^a", ok: true, sel: cmd.ContextSelector{Kind: cmd.SelectPrimary, Contexts: []string{"a"}}},
		"ctx_remove_l":   {line: "ctx -l", ok: true, sel: adjust(nil, []string{"l"})},
		"pods_add":       {line: "pods @+a", ok: true, sel: adjust([]string{"a"}, nil)},
		"pods_remove":    {line: "pods @-a,-b", ok: true, sel: adjust(nil, []string{"a", "b"})},
		"pods_primary":   {line: "pods @^a", ok: true, sel: cmd.ContextSelector{Kind: cmd.SelectPrimary, Contexts: []string{"a"}}},
		"pods_quoted":    {line: `pods @"-odd"`, ok: true, sel: one("-odd")},
		"pods_mixed":     {line: "pods @+a,b", ok: true, err: true},
		"pods_add_ns":    {line: "pods kube-system @+a", ok: true, sel: adjust([]string{"a"}, nil), ns: "kube-system"},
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

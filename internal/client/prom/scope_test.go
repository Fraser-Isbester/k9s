// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom_test

import (
	"testing"

	"github.com/derailed/k9s/internal/client/prom"
	"github.com/stretchr/testify/assert"
)

func TestScoped(t *testing.T) {
	const scope = `cluster="east", location="us"`
	in := `cluster="east",location="us"`
	uu := map[string]struct {
		q  string
		ok bool
	}{
		"bare":             {`up`, false},
		"scoped":           {`up{` + in + `}`, true},
		"spaced":           {`up{ job="a", location = "us" , cluster='east' }`, true},
		"one-of-two":       {`up{cluster="east"}`, false},
		"other-label":      {`up{other_cluster="east",location="us"}`, false},
		"other-value":      {`up{cluster="west",location="us"}`, false},
		"regex-op":         {`up{cluster=~"east",location="us"}`, false},
		"in-a-string":      {`label_replace(up, "x", "{` + in + `}", "y", "")`, false},
		"second-unscoped":  {`sum(up{` + in + `}) + sum(up)`, false},
		"both-scoped":      {`sum(up{` + in + `}) / on(job) group_left sum(up{` + in + `})`, true},
		"rate":             {`sum by (pod) (rate(cpu_total{` + in + `}[5m]))`, true},
		"rate-unscoped":    {`sum by (pod) (rate(cpu_total[5m]))`, false},
		"grouping-after":   {`sum(rate(cpu_total{` + in + `}[5m])) without (pod, cluster)`, true},
		"nameless":         {`{__name__="up",` + in + `}`, true},
		"nameless-open":    {`{__name__="up"}`, false},
		"quoted-metric":    {`{"up.total",` + in + `}`, true},
		"set-op":           {`up{` + in + `} and on(pod) ready{` + in + `}`, true},
		"set-op-unscoped":  {`up{` + in + `} unless ready`, false},
		"metric-named-and": {`sum(and)`, false},
		"metric-named-on":  {`sum(on)`, false},
		"metric-named-or":  {`up{` + in + `} + on(job) or`, false},
		"group-left-bare":  {`sum(group_left)`, false},
		"group-left-list":  {`a{` + in + `} * on(job) group_left(team) b{` + in + `}`, true},
		"bool-and-offset":  {`up{` + in + `} offset 5m > bool 0`, true},
		"at-modifier":      {`up{` + in + `} @ start()`, true},
		"subquery":         {`max_over_time(rate(x:y{` + in + `}[1m])[10m:30s])`, true},
		"recording-rule":   {`job:up:sum`, false},
		"no-selector":      {`vector(1) + 2.5e3`, true},
		"comment":          {"up{" + in + "} # or all of up", true},
		"or-in-braces":     {`up{cluster="east" or cluster="west"}`, false},
		"unterminated":     {`up{cluster="east"`, false},
		"scope-in-comment": {"up # {" + in + "}", false},
	}
	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			err := prom.Scoped(u.q, scope)
			if u.ok {
				assert.NoError(t, err)
			} else {
				assert.Error(t, err)
			}
		})
	}

	assert.NoError(t, prom.Scoped(`sum(up)`, ""), "a source of one cluster has no scope to carry")
}

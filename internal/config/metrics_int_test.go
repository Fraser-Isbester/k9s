// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestExpandMatchers(t *testing.T) {
	uu := map[string]struct {
		in, ctx, cluster, want string
	}{
		"none":         {in: `a="b"`, ctx: "c", want: `a="b"`},
		"context":      {in: `cluster="${context}"`, ctx: "prod-eu", want: `cluster="prod-eu"`},
		"cluster":      {in: `cluster="${cluster}"`, ctx: "ctx", cluster: "kind", want: `cluster="kind"`},
		"cluster-less": {in: `cluster="${cluster}"`, ctx: "ctx", want: `cluster="ctx"`},
		"both":         {in: `a="${context}",b="${cluster}"`, ctx: "x", cluster: "y", want: `a="x",b="y"`},
		"escaped":      {in: `cluster="${context}"`, ctx: `we"ird\ctx`, want: `cluster="we\"ird\\ctx"`},
	}
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.want, expandMatchers(u.in, u.ctx, u.cluster))
		})
	}
}

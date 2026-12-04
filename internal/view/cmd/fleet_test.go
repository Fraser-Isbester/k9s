// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package cmd_test

import (
	"testing"

	"github.com/derailed/k9s/internal/view/cmd"
	"github.com/stretchr/testify/assert"
)

func TestInterpreterFleetCmd(t *testing.T) {
	uu := map[string]struct {
		line string
		is   bool
		sub  string
		args []string
	}{
		"bare":          {line: "fleet"},
		"plural":        {line: "fleets"},
		"filter":        {line: "fleet /prod"},
		"flag":          {line: "fleet -l x"},
		"save":          {line: "fleet save prod", is: true, sub: "save", args: []string{"prod"}},
		"save_plural":   {line: "fleets save prod", is: true, sub: "save", args: []string{"prod"}},
		"save_case":     {line: "fleet SAVE Prod", is: true, sub: "save", args: []string{"Prod"}},
		"save_no_name":  {line: "fleet save", is: true, sub: "save", args: []string{}},
		"save_too_many": {line: "fleet save a b", is: true, sub: "save", args: []string{"a", "b"}},
		"rm":            {line: "fleet rm prod", is: true, sub: "rm", args: []string{"prod"}},
		"unknown":       {line: "fleet nope", is: true, sub: "nope", args: []string{}},
		"not_fleet":     {line: "pods save prod"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			p := cmd.NewInterpreter(u.line)
			assert.Equal(t, u.is, p.IsFleetCmd())
			sub, args, ok := p.FleetArgs()
			assert.Equal(t, u.is, ok)
			assert.Equal(t, u.sub, sub)
			if u.is {
				assert.Equal(t, u.args, args)
			}
		})
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package cmd

import (
	"regexp"

	"k8s.io/apimachinery/pkg/util/sets"
)

const (
	cowCmd         = "cow"
	canCmd         = "can"
	nsFlag         = "-n"
	filterFlag     = "/"
	labelFlagEq    = "="
	labelFlagEqs   = "=="
	labelFlagNotEq = "!="
	labelFlagIn    = " in "
	labelFlagNotin = " notin "
	labelFlagQuote = "'"
	labelFlag      = "-l"
	fuzzyFlag      = "-f"
	contextFlag    = "@"
)

var (
	labelFlags = []string{
		labelFlagEq,
		labelFlagEqs,
		labelFlagNotEq,
		labelFlagIn,
		labelFlagNotin,
	}
	rbacRX = regexp.MustCompile(`^can\s+([ugs]):\s*([\w-:]+)\s*$`)

	contextCmd = sets.New(
		"ctx",
		"context",
		"contexts",
	)
	fleetCmd = sets.New(
		"fleet",
		"fleets",
	)
	namespaceCmd = sets.New(
		"ns",
		"namespace",
		"namespaces",
	)
	dirCmd = sets.New(
		"dir",
		"dirs",
		"d",
		"ls",
	)
	bailCmd = sets.New(
		"q",
		"q!",
		"qa",
		"Q",
		"quit",
		"exit",
	)
	helpCmd = sets.New(
		"?",
		"h",
		"help",
	)
	aliasCmd = sets.New(
		"a",
		"alias",
		"aliases",
	)
	agentCmd = sets.New(
		"agent",
	)
	flowCmd = sets.New(
		"flow",
		"inbound",
	)
	xrayCmd = sets.New(
		"x",
		"xr",
		"xray",
	)
)

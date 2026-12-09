// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"context"
	"testing"

	"github.com/derailed/k9s/internal/flow/source"
	"github.com/stretchr/testify/assert"
)

// A source that reads the pods is handed the pods the lane knows, and whether
// it knows them yet.
func TestFlowSamplesWithThePodsOfTheLane(t *testing.T) {
	a := newFakeCluster("alpha", "web-1", "web-2")
	e := newFlowEnv(t, a)
	e.model.Start(context.Background())

	tg := nextTarget(t, a, func(tg *source.Target) bool { return tg.PodsKnown })

	var names []string
	for _, p := range tg.Pods {
		names = append(names, p.Name)
	}
	assert.Equal(t, []string{"web-1", "web-2"}, names)
}

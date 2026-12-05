// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client_test

import (
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
)

func TestStaleWindowIsWhatTheSourceServesAGoodAnswerFor(t *testing.T) {
	assert.Equal(t, 30*time.Second, (&client.MetricsSpec{}).StaleWindow(), "twice the default ttl")
	assert.Equal(t, 20*time.Second, (&client.MetricsSpec{TTL: 10 * time.Second}).StaleWindow())
	assert.Equal(t, 3*time.Second, (&client.MetricsSpec{TTL: time.Second, StaleAfter: 3 * time.Second}).StaleWindow())
	assert.Equal(t, 10*time.Second, (&client.MetricsSpec{TTL: 10 * time.Second, StaleAfter: time.Second}).StaleWindow(), "never below the ttl")
}

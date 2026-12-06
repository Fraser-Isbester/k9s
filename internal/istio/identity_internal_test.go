// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestIDRetryGrowsAndIsCapped(t *testing.T) {
	assert.Equal(t, 5*time.Second, idRetry(1))
	assert.Equal(t, 10*time.Second, idRetry(2))
	assert.Equal(t, 20*time.Second, idRetry(3))
	assert.Equal(t, idRetryMax, idRetry(10))
	assert.Equal(t, idRetryMax, idRetry(1000))
}

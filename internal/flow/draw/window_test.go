// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package draw

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestWindowSpan(t *testing.T) {
	assert.Equal(t, "1m", windowSpan(time.Minute, time.Minute))
	assert.Equal(t, "1m", windowSpan(time.Minute, 0), "a snapshot that does not tell a longest")
	assert.Equal(t, "4m", windowSpan(4*time.Minute, 4*time.Minute))
	assert.Equal(t, "1m–4m", windowSpan(time.Minute, 4*time.Minute), "lanes that read with different windows")
	assert.Empty(t, windowSpan(0, 0))
}

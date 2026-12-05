// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package flow

import (
	"context"
	"errors"
	"strings"
)

// maxReason bounds a reason, which is shown on one line of a lane.
const maxReason = 80

// Reason words an error for a lane: the most specific message of its chain,
// which says what failed without repeating how the call got there, on one line.
func Reason(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	}

	inner := err
	for u := errors.Unwrap(inner); u != nil; u = errors.Unwrap(inner) {
		inner = u
	}
	msg := strings.Join(strings.Fields(inner.Error()), " ")
	if r := []rune(msg); len(r) > maxReason {
		msg = string(r[:maxReason-1]) + "…"
	}

	return msg
}

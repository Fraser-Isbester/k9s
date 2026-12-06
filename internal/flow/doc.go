// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package flow holds the domain of the per-service inbound traffic view: what
// was measured in each cluster, how the readings combine, and nothing else.
//
// It is pure. It imports only the standard library, starts no goroutine, reads
// no clock and talks to no cluster; callers hand in samples and a time and get
// a Snapshot back.
//
// "No data" is a first-class answer. A Measure that was never set, a lane
// whose cluster is down and a service nobody queried all read as missing, and
// a missing reading is never turned into 0: a zero is only ever an observed
// zero (an idle service). Renderers must handle the missing branch.
package flow

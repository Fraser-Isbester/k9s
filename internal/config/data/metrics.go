// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package data

// MetricsBinding ties a context, or the members of a fleet, to a metrics
// source defined in the k9s configuration.
type MetricsBinding struct {
	// Source names a source of k9s.metrics.sources, or one of the reserved
	// names metrics-server and discover.
	Source string `json:"source" yaml:"source"`
	// Matchers are extra label matchers, replacing the source's own.
	Matchers string `json:"matchers,omitempty" yaml:"matchers,omitempty"`
}

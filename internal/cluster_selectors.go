// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package internal

import (
	"k8s.io/apimachinery/pkg/labels"
)

// KeyClusterSelectors carries the ClusterSelectors that narrow a table merged
// across a fleet to the clusters of an object, each listed with the selector of
// the object it has.
const KeyClusterSelectors ContextKey = "clusterSelectors"

// KeyClusterSelector carries the selector of the cluster being listed, once the
// table has picked it from the ClusterSelectors.
const KeyClusterSelector ContextKey = "clusterSelector"

// ClusterSelector is what a cluster of a group is listed with.
type ClusterSelector struct {
	// Labels selects what hangs from the object of the cluster.
	Labels labels.Selector
	// Err tells why the cluster can't be listed: what the object of it selects
	// is not known. It is shown as the cluster failing, never as it having
	// nothing, nor listed with another cluster's selector.
	Err error
}

// ClusterSelectors is the selector each cluster of a group is listed with, by
// cluster name. A cluster that is not in it is not listed.
type ClusterSelectors map[string]ClusterSelector

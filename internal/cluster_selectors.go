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

// ClusterSelector tells what a cluster of a group is listed with: the labels
// that select what hangs from the object the cluster has. It is asked each time
// the cluster is listed, by the listing and within its deadline, so that a
// cluster that is slow to tell holds up no other, and one that could not tell
// is listed once it can. An error is why the cluster can't be listed: it is
// shown as the cluster failing, never as it having nothing, nor is it listed
// with another cluster's selector.
type ClusterSelector func() (labels.Selector, error)

// ClusterSelectors is the selector each cluster of a group is listed with, by
// cluster name. A cluster that is not in it is not listed.
type ClusterSelectors map[string]ClusterSelector

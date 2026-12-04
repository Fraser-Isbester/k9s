// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"github.com/derailed/k9s/internal/client"
	"github.com/fvbommel/sortorder"
)

// ClusterColName is the name of the column holding the cluster a row comes
// from in a table merged across a fleet.
const ClusterColName = "CLUSTER"

// IsClusterHeader returns true if the header carries a leading cluster column,
// i.e. it belongs to a table merged across a fleet.
func (h Header) IsClusterHeader() bool {
	return len(h) > 0 && h[0].Name == ClusterColName
}

// idLess orders row IDs naturally. For cluster qualified IDs, the cluster is
// the last criterion, so the same object in several clusters sorts adjacently.
func idLess(id1, id2 string) bool {
	c1, p1 := client.SplitClusterFQN(id1)
	c2, p2 := client.SplitClusterFQN(id2)
	if p1 == p2 {
		return sortorder.NaturalLess(c1, c2)
	}

	return sortorder.NaturalLess(p1, p2)
}

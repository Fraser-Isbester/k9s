// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"cmp"

	"github.com/derailed/k9s/internal/client"
	"github.com/fvbommel/sortorder"
)

// ClusterColName is the name of the column holding the cluster a row comes
// from in a table merged across a fleet.
const ClusterColName = "CLUSTER"

const (
	// ClustersColName is the name of the column that tells, in a table whose
	// rows stand for an object on every cluster that has it, which clusters
	// those are.
	ClustersColName = "CLUSTERS"
	// ByClusterColName is the name of the column that shows, beside each of
	// those clusters, what one of the columns holds there.
	ByClusterColName = "BY-CLUSTER"
)

// IsClusterHeader returns true if the header carries a leading cluster column,
// i.e. it belongs to a table merged across a fleet.
func (h Header) IsClusterHeader() bool {
	return len(h) > 0 && (h[0].Name == ClusterColName || h[0].Name == ClustersColName)
}

// idLess orders row IDs naturally. For cluster qualified IDs, the cluster is
// the last criterion, so the same object in several clusters sorts adjacently.
func idLess(id1, id2 string) bool {
	return idsLess(id1, id2, "", "")
}

// rowIDLess is idLess for rows: the cluster is told by the name the row shows
// for it, if it has one, which is what the user sorts by.
func rowIDLess(r1, r2 *Row, clusterCol int) bool {
	return idsLess(r1.ID, r2.ID, shownCluster(r1, clusterCol), shownCluster(r2, clusterCol))
}

// shownCluster returns what a merged row shows in its cluster column: the
// cluster's alias, if it has one.
func shownCluster(r *Row, col int) string {
	if r.Cluster == "" || col < 0 || col >= len(r.Fields) {
		return ""
	}

	return r.Fields[col]
}

func idsLess(id1, id2, label1, label2 string) bool {
	c1, p1 := client.SplitClusterFQN(id1)
	c2, p2 := client.SplitClusterFQN(id2)
	if p1 == p2 {
		if label1 != "" || label2 != "" {
			return sortorder.NaturalLess(cmp.Or(label1, c1), cmp.Or(label2, c2))
		}

		return sortorder.NaturalLess(c1, c2)
	}

	return sortorder.NaturalLess(p1, p2)
}

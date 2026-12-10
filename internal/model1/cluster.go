// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model1

import (
	"cmp"
	"strconv"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/fvbommel/sortorder"
)

// ClusterColName is the name of the column holding the cluster a row comes
// from in a table merged across a fleet.
const ClusterColName = "CLUSTER"

const (
	// ClustersColName is the name of the column that tells, in a table whose
	// rows stand for an object on every cluster that has it, how many clusters
	// those are.
	ClustersColName = "CLUSTERS"
	// ClusterNamesColName is the name of the wide column that names those
	// clusters.
	ClusterNamesColName = "CLUSTER-NAMES"
	// ByClusterColName is the name of the wide column that shows, beside each of
	// those clusters, what one of the columns holds there.
	ByClusterColName = "BY-CLUSTER"
)

// maxNamedClusters is how many clusters a cell of a table of groups names
// before it only counts the others.
const maxNamedClusters = 5

// ClusterColIndex returns the index of the column that tells the cluster of a
// row (CLUSTER), wherever it is, or else of the one that tells how many
// clusters have it (CLUSTERS). CLUSTER comes first: a resource may have a
// CLUSTERS column of its own beside it. It returns -1 if the header has none.
func (h Header) ClusterColIndex() int {
	if i, ok := h.IndexOf(ClusterColName, true); ok {
		return i
	}
	if i, ok := h.IndexOf(ClustersColName, true); ok {
		return i
	}

	return -1
}

// IsClusterHeader returns true if the header carries a cluster column, i.e. it
// belongs to a table merged across a fleet.
func (h Header) IsClusterHeader() bool {
	return h.ClusterColIndex() >= 0
}

// ClusterCount is what the CLUSTERS column holds: how many clusters have the
// object, marked as unknown if some cluster could not be read, and may have it.
func ClusterCount(n int, unknown bool) string {
	s := strconv.Itoa(n)
	if unknown {
		s += Unknown
	}

	return s
}

// CapNames joins the entries of a cell that lists clusters. It lists the first
// few and counts the others in an entry of its own, as in a|b|c|d|e|+95: the
// count is never part of a name, whatever a cluster is called.
func CapNames(ss []string) string {
	if len(ss) <= maxNamedClusters {
		return strings.Join(ss, "|")
	}

	return strings.Join(ss[:maxNamedClusters], "|") + "|+" + strconv.Itoa(len(ss)-maxNamedClusters)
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

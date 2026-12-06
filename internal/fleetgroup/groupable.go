// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleetgroup

import (
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/client"
)

// Ungrouped lists the resources whose rows stay one per cluster in a fleet: what
// is per cluster by nature, such as pods and nodes, what is made of other
// objects, and the views k9s makes up. They are named as the API does, in
// lowercase. Only a resource whose renderer tells how its rows are folded is
// grouped at all: this list keeps these out should one ever tell.
var Ungrouped = []string{
	"pods", "nodes", "events", "replicasets", "jobs",
	"endpoints", "endpointslices", "leases",
	"persistentvolumes", "certificatesigningrequests",
	// Navigation: picking one of these, which a group row can't yet do, leads
	// to the cluster's own namespace or custom resources.
	"namespaces", "customresourcedefinitions",
	// Made up by k9s.
	"portforwards", "helm", "helm-history", "gpu", "drift", "traffic", "mesh",
}

// Groupable tells if the rows of a resource may be folded across the clusters of
// a fleet, if its renderer knows how. extra names more resources to leave alone, by resource name
// (deployments), or by group and resource (apps/deployments), or in full
// (apps/v1/deployments).
func Groupable(gvr *client.GVR, extra []string) bool {
	if gvr == nil {
		return false
	}
	names := []string{strings.ToLower(gvr.R()), strings.ToLower(gvr.String())}
	if g := gvr.G(); g != "" {
		names = append(names, strings.ToLower(g+"/"+gvr.R()))
	}
	for _, list := range [][]string{Ungrouped, extra} {
		for _, e := range list {
			if slices.Contains(names, strings.ToLower(strings.TrimSpace(e))) {
				return false
			}
		}
	}

	return true
}

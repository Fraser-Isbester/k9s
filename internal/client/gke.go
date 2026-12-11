// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"strings"

	"github.com/derailed/k9s/internal/client/prom"
)

// GKERef names a GKE cluster the way Google does in the telemetry of the
// project it runs in.
type GKERef struct {
	Project, Location, Cluster string
}

// String renders the reference as project/location/cluster.
func (r GKERef) String() string { return r.Project + "/" + r.Location + "/" + r.Cluster }

// Matchers are the label matchers that pick the series of the cluster out of
// the ones of its project, without braces.
func (r GKERef) Matchers() string {
	return "cluster=" + prom.Quote(r.Cluster) +
		",location=" + prom.Quote(r.Location) +
		",project_id=" + prom.Quote(r.Project)
}

// ParseGKE reads the name gcloud gives to the kube context and the cluster of a
// GKE cluster: gke_<project>_<location>_<cluster>. A project ID, a location
// and a cluster name hold no underscore, so anything else than four parts, or
// a part that is blank or holds something a name does not, is not one.
func ParseGKE(name string) (GKERef, bool) {
	parts := strings.Split(name, "_")
	if len(parts) != 4 || parts[0] != "gke" {
		return GKERef{}, false
	}
	for _, p := range parts[1:] {
		if !gkeName(p) {
			return GKERef{}, false
		}
	}

	return GKERef{Project: parts[1], Location: parts[2], Cluster: parts[3]}, true
}

// GKEOf tells which GKE cluster a context is of. The name of its cluster in the
// kubeconfig is tried first, as people rename their contexts, then the name of
// the context.
func GKEOf(cluster, context string) (GKERef, bool) {
	if r, ok := ParseGKE(cluster); ok {
		return r, true
	}

	return ParseGKE(context)
}

// gkeName is true for what the name of a project (which may be scoped by a
// domain), a location or a cluster is made of.
func gkeName(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '.', r == ':':
		default:
			return false
		}
	}

	return true
}

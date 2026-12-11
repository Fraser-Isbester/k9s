// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"fmt"
	"strings"
)

// GKECluster identifies a Google Kubernetes Engine cluster parsed from a
// standard kubeconfig cluster or context name (`gke_<project>_<location>_<name>`).
type GKECluster struct {
	Project  string
	Location string
	Name     string
}

// ParseGKEName parses a `gke_<project>_<location>_<cluster>` identifier.
func ParseGKEName(name string) (GKECluster, bool) {
	rest, ok := strings.CutPrefix(strings.TrimSpace(name), "gke_")
	if !ok {
		return GKECluster{}, false
	}
	parts := strings.SplitN(rest, "_", 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return GKECluster{}, false
	}

	return GKECluster{
		Project:  parts[0],
		Location: parts[1],
		Name:     parts[2],
	}, true
}

// Matchers returns the PromQL label matchers scoping GMP queries to this cluster.
func (g GKECluster) Matchers() string {
	return fmt.Sprintf("cluster=%q,location=%q,project_id=%q", g.Name, g.Location, g.Project)
}

// GKEFromConfig extracts a GKECluster from a kubeconfig's active cluster or context name.
func GKEFromConfig(cfg *Config) (GKECluster, bool) {
	if cfg == nil {
		return GKECluster{}, false
	}
	if name, err := cfg.CurrentClusterName(); err == nil {
		if g, ok := ParseGKEName(name); ok {
			return g, true
		}
	}
	if name, err := cfg.CurrentContextName(); err == nil {
		if g, ok := ParseGKEName(name); ok {
			return g, true
		}
	}

	return GKECluster{}, false
}

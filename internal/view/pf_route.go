// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"
	"strings"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/port"
)

// portHeldErr refuses tunnels whose local port a forward of any cluster of the
// fleet already holds, and names the holder. Forwards of different clusters
// share the one host: a port can only be given to one of them.
func (a *App) portHeldErr(pts port.PortTunnels) error {
	if !a.isFleet() {
		return nil
	}
	for _, pt := range pts {
		lp, _, _ := strings.Cut(pt.PortMap(), ":")
		for _, s := range a.fleet.Sessions() {
			f := s.Factory()
			if f == nil {
				continue
			}
			if h, ok := f.ForwarderHolding(lp, pt.Address); ok {
				return fmt.Errorf("local port %s is already forwarded to %s on cluster %s", lp, h.FQN(), a.clusterLabel(string(s.Name())))
			}
		}
	}

	return nil
}

// benchSet is where the benchmarks of a context are configured and kept.
type benchSet struct {
	// File is the benchmark configuration of the context.
	File string
	// Dir holds the results of the benchmarks run in the context.
	Dir              string
	Cluster, Context string
}

// benchFor returns the benchmark set of the context the cluster of a row is
// reached with. A path that names no cluster is the active context's own.
func (a *App) benchFor(path string) (benchSet, error) {
	if cluster, _ := clusterOf(path); cluster == "" {
		ct, err := a.Config.K9s.ActiveContext()
		if err != nil {
			return benchSet{}, err
		}

		return benchSet{
			File:    a.BenchFile,
			Dir:     benchDir(a.Config),
			Cluster: ct.ClusterName,
			Context: a.Config.K9s.ActiveContextName(),
		}, nil
	}

	r, err := a.ref(path)
	if err != nil {
		return benchSet{}, err
	}
	cluster, err := a.Config.ActiveClusterName(r.Context)
	if err != nil {
		return benchSet{}, fmt.Errorf("cluster %q: %w", r.Cluster, err)
	}
	file, err := config.EnsureBenchmarksCfgFile(cluster, r.Context)
	if err != nil {
		return benchSet{}, fmt.Errorf("cluster %q: %w", r.Cluster, err)
	}

	return benchSet{File: file, Dir: benchDirFor(cluster, r.Context), Cluster: cluster, Context: r.Context}, nil
}

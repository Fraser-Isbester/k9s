// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"
	"strings"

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

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package view

import (
	"fmt"

	"github.com/derailed/k9s/internal/fleet"
)

// sessionRefs returns every cluster the app can act on. An app without a
// fleet has the one cluster it is connected to.
func (a *App) sessionRefs() []rowRef {
	var rr []rowRef
	if a.fleet != nil {
		for _, s := range a.fleet.Sessions() {
			if s.Conn() == nil || s.Factory() == nil || (a.multiCluster() && s.Health() == fleet.Failed) {
				continue
			}
			rr = append(rr, rowRef{
				Cluster: string(s.Name()),
				Context: s.Context(),
				Session: s,
				Factory: s.Factory(),
				Conn:    s.Conn(),
			})
		}
	}
	if len(rr) == 0 {
		if r, err := a.ref(""); err == nil {
			rr = append(rr, r)
		}
	}

	return rr
}

// nodeShellAvailable tells if a node shell may be opened on a cluster of the
// fleet, which is up to the feature gate of its context.
func (a *App) nodeShellAvailable() bool {
	if a.Config.K9s.ShellPod == nil {
		return false
	}
	contexts := a.Config.FleetSelection().Contexts
	if len(contexts) == 0 {
		contexts = []string{a.Config.K9s.ActiveContextName()}
	}
	for _, c := range contexts {
		if ct, err := a.Config.K9s.ContextFor(c); err == nil && ct.FeatureGates.NodeShell {
			return true
		}
	}

	return false
}

// nodeShellErr refuses a node shell on a cluster whose context has no node
// shells: each context opts in on its own.
func (a *App) nodeShellErr(r *rowRef) error {
	ct, err := a.Config.K9s.ContextFor(r.Context)
	if err != nil {
		return fmt.Errorf("node shell refused: context %q: %w", r.Context, err)
	}
	if !ct.FeatureGates.NodeShell || a.Config.K9s.ShellPod == nil {
		return fmt.Errorf("node shell refused: context %q has no node shell, enable its nodeShell feature gate", r.Context)
	}

	return nil
}

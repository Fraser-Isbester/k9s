// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/derailed/k9s/internal/fleet"
)

type permsOutput struct {
	Summary   string               `json:"summary"`
	Profile   fleet.PermProfile    `json:"profile"`
	Namespace string               `json:"namespace,omitempty"`
	Total     int                  `json:"total"`
	Groups    []fleet.PermGroup    `json:"groups"`
	Clusters  []fleet.ClusterPerms `json:"clusters,omitempty"`
}

func readCheckPerms(cc *callCtx) (*output, error) {
	profile, err := fleet.ParsePermProfile(cc.a.Profile)
	if err != nil {
		return nil, err
	}

	sessions, err := cc.r.resolveTargetSessions("", cc.a.Clusters, true)
	if err != nil {
		return nil, err
	}

	opts := fleet.PermOptions{
		Sessions:  sessions,
		Namespace: cc.a.Namespace,
		Profile:   profile,
	}

	if cc.r.o.PromClient != nil {
		opts.TelemetryCheck = func(ctx context.Context, sess *fleet.Session) (bool, string, error) {
			pc, perr := cc.r.o.PromClient(sess)
			if perr != nil {
				return false, "", perr
			}
			if _, _, qerr := pc.Instant(ctx, "up", time.Time{}); qerr != nil {
				return false, "", qerr
			}
			return true, "prom", nil
		}
	}

	report := fleet.CheckPermissions(cc.ctx, nil, &opts)
	out := permsOutput{
		Summary:   report.Summary(),
		Profile:   report.Profile,
		Namespace: report.Namespace,
		Total:     report.Total,
		Groups:    report.Groups,
	}
	// Include per-cluster breakdown when the fleet is small enough to stay concise.
	if report.Total <= 20 {
		out.Clusters = report.Clusters
	}

	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return nil, err
	}

	return &output{
		text: string(raw),
		note: fmt.Sprintf("%d cluster(s)", report.Total),
	}, nil
}

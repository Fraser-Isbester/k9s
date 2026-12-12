// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleet

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/client"
)

// PermProfile names a capability tier checked during permission preflight.
type PermProfile string

const (
	PermProfileAll       PermProfile = "all"
	PermProfileRead      PermProfile = "read"
	PermProfileDebug     PermProfile = "debug"
	PermProfileRemediate PermProfile = "remediate"
	PermProfileTelemetry PermProfile = "telemetry"
)

// ParsePermProfile validates and normalizes a permission profile name.
// Empty string defaults to PermProfileAll.
func ParsePermProfile(s string) (PermProfile, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", string(PermProfileAll):
		return PermProfileAll, nil
	case string(PermProfileRead):
		return PermProfileRead, nil
	case string(PermProfileDebug):
		return PermProfileDebug, nil
	case string(PermProfileRemediate):
		return PermProfileRemediate, nil
	case string(PermProfileTelemetry):
		return PermProfileTelemetry, nil
	default:
		return "", fmt.Errorf("unknown permission profile %q: expected all, read, debug, remediate, or telemetry", s)
	}
}

// PermOptions configures CheckPermissions.
type PermOptions struct {
	// Sessions overrides which sessions to check. If empty, all sessions from fleet are checked.
	Sessions []*Session
	// Namespace is the target namespace for namespaced resources (empty = all namespaces).
	Namespace string
	// Profile filters which capability tiers to check. Empty defaults to PermProfileAll.
	Profile PermProfile
	// Concurrency bounds parallel cluster checks (default 16).
	Concurrency int
	// Timeout bounds each cluster's permission check (default 5s).
	Timeout time.Duration
	// CanI optionally overrides RBAC checks (primarily for testing).
	CanI func(ctx context.Context, sess *Session, ns string, gvr *client.GVR, verb string) (bool, error)
	// TelemetryCheck optionally overrides PromQL/GMP reachability checks (primarily for testing).
	// Returns (reachable, detail, err).
	TelemetryCheck func(ctx context.Context, sess *Session) (bool, string, error)
}

// PermTier summarizes a single capability tier (read, debug, remediate, telemetry).
type PermTier struct {
	Allowed bool     `json:"allowed"`
	Missing []string `json:"missing,omitempty"`
	Detail  string   `json:"detail,omitempty"`
}

// ClusterPerms holds the permission preflight result for one cluster.
type ClusterPerms struct {
	Cluster   ClusterName   `json:"cluster"`
	Namespace string        `json:"namespace,omitempty"`
	Profile   PermProfile   `json:"profile"`
	Read      *PermTier     `json:"read,omitempty"`
	Debug     *PermTier     `json:"debug,omitempty"`
	Remediate *PermTier     `json:"remediate,omitempty"`
	Telemetry *PermTier     `json:"telemetry,omitempty"`
	Missing   []string      `json:"missing,omitempty"`
	Error     string        `json:"error,omitempty"`
	TimedOut  bool          `json:"timedOut,omitempty"`
	Duration  time.Duration `json:"duration,omitempty"`
}

// TierLabel returns a compact label for this cluster's permission posture
// (e.g. "FULL", "READ+DEBUG only", "NONE", "ERROR").
func (cp ClusterPerms) TierLabel() string {
	if cp.Error != "" {
		return "ERROR"
	}

	var checked, allowed []string
	add := func(name string, t *PermTier) {
		if t == nil {
			return
		}
		checked = append(checked, name)
		if t.Allowed {
			allowed = append(allowed, name)
		}
	}
	add("READ", cp.Read)
	add("DEBUG", cp.Debug)
	add("REMEDIATE", cp.Remediate)
	add("TELEMETRY", cp.Telemetry)

	if len(checked) == 0 {
		return "NONE"
	}
	if len(allowed) == len(checked) {
		return "FULL"
	}
	if len(allowed) == 0 {
		return "NONE"
	}

	return strings.Join(allowed, "+") + " only"
}

// PermGroup aggregates clusters that share an identical permission posture.
type PermGroup struct {
	Label    string        `json:"label"`
	Missing  []string      `json:"missing,omitempty"`
	Error    string        `json:"error,omitempty"`
	Clusters []ClusterName `json:"clusters"`
}

// PermReport is the fleet-wide permission preflight report.
type PermReport struct {
	Profile   PermProfile    `json:"profile"`
	Namespace string         `json:"namespace,omitempty"`
	Total     int            `json:"total"`
	Clusters  []ClusterPerms `json:"clusters"`
	Groups    []PermGroup    `json:"groups"`
}

// Summary formats a compact, human-readable multi-line summary of the report,
// grouping identical results across clusters.
func (r PermReport) Summary() string {
	if r.Total == 0 {
		return "0/0 clusters: no clusters checked"
	}
	lines := make([]string, 0, len(r.Groups))
	for _, g := range r.Groups {
		var line string
		switch {
		case g.Error != "":
			line = fmt.Sprintf("%d/%d clusters: ERROR (%s)", len(g.Clusters), r.Total, g.Error)
		case len(g.Missing) > 0:
			line = fmt.Sprintf("%d/%d clusters: %s (missing: %s)", len(g.Clusters), r.Total, g.Label, strings.Join(g.Missing, ", "))
		default:
			line = fmt.Sprintf("%d/%d clusters: %s", len(g.Clusters), r.Total, g.Label)
		}
		lines = append(lines, line)
	}

	return strings.Join(lines, "\n")
}

type rbacProbe struct {
	gvr           *client.GVR
	label         string
	verbs         []string
	clusterScoped bool
}

var (
	readProbes = []rbacProbe{
		{gvr: client.PodGVR, label: "pods", verbs: []string{"get", "list", "watch"}},
		{gvr: client.DpGVR, label: "deployments", verbs: []string{"get", "list", "watch"}},
		{gvr: client.EvGVR, label: "events", verbs: []string{"get", "list", "watch"}},
		{gvr: client.NodeGVR, label: "nodes", verbs: []string{"get", "list", "watch"}, clusterScoped: true},
	}
	debugProbes = []rbacProbe{
		{gvr: client.PodGVR.WithSubResource("log"), label: "pods/log", verbs: []string{"get"}},
		{gvr: client.PodGVR.WithSubResource("exec"), label: "pods/exec", verbs: []string{"create"}},
		{gvr: client.PodGVR.WithSubResource("portforward"), label: "pods/portforward", verbs: []string{"create"}},
	}
	remediateProbes = []rbacProbe{
		{gvr: client.DpGVR, label: "deployments", verbs: []string{"patch", "update", "delete"}},
		{gvr: client.PodGVR, label: "pods", verbs: []string{"patch", "update", "delete"}},
		{gvr: client.StsGVR, label: "statefulsets", verbs: []string{"patch", "update", "delete"}},
		{gvr: client.DsGVR, label: "daemonsets", verbs: []string{"patch", "update", "delete"}},
	}
)

// CheckPermissions runs a parallel permission preflight across the target
// sessions using NewCollector, checking RBAC via each session's CanI cache
// and optional PromQL/GMP reachability when telemetry is included.
func CheckPermissions(ctx context.Context, f *Fleet, opts PermOptions) PermReport {
	profile := opts.Profile
	if profile == "" {
		profile = PermProfileAll
	}

	sessions := opts.Sessions
	if len(sessions) == 0 && f != nil {
		sessions = f.Sessions()
	}

	report := PermReport{
		Profile:   profile,
		Namespace: opts.Namespace,
		Total:     len(sessions),
	}
	if len(sessions) == 0 {
		return report
	}

	collector := NewCollector[ClusterPerms](opts.Concurrency, opts.Timeout)
	summary := collector.Collect(ctx, sessions, func(cctx context.Context, sess *Session) (ClusterPerms, error) {
		return checkSessionPerms(cctx, sess, opts.Namespace, profile, opts), nil
	})

	clusters := make([]ClusterPerms, 0, len(summary.Results))
	for _, r := range summary.Results {
		cp := r.Value
		cp.Cluster = r.Cluster
		cp.Namespace = opts.Namespace
		cp.Profile = profile
		cp.Duration = r.Duration
		if r.Err != nil {
			cp.Error = r.Err.Error()
			cp.TimedOut = r.TimedOut
		}
		clusters = append(clusters, cp)
	}

	slices.SortFunc(clusters, func(a, b ClusterPerms) int {
		return strings.Compare(string(a.Cluster), string(b.Cluster))
	})

	report.Clusters = clusters
	report.Groups = groupClusterPerms(clusters)

	return report
}

func checkSessionPerms(
	ctx context.Context,
	sess *Session,
	ns string,
	profile PermProfile,
	opts PermOptions,
) ClusterPerms {
	cp := ClusterPerms{
		Cluster:   sess.Name(),
		Namespace: ns,
		Profile:   profile,
	}

	canI := opts.CanI
	if canI == nil {
		conn := sess.Conn()
		if conn == nil {
			if err := sess.Err(); err != nil {
				cp.Error = fmt.Sprintf("cluster is %s: %v", sess.Health(), err)
			} else {
				cp.Error = fmt.Sprintf("cluster is %s: not connected", sess.Health())
			}
			return cp
		}
		canI = func(_ context.Context, _ *Session, namespace string, gvr *client.GVR, verb string) (bool, error) {
			return conn.CanI(namespace, gvr, "", []string{verb})
		}
	}

	runTier := func(probes []rbacProbe) (*PermTier, error) {
		tier := &PermTier{Allowed: true}
		for _, p := range probes {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			targetNS := ns
			if p.clusterScoped {
				targetNS = client.ClusterScope
			}
			for _, v := range p.verbs {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				ok, err := canI(ctx, sess, targetNS, p.gvr, v)
				if err != nil {
					if errors.Is(err, client.ErrAccessDenied) {
						tier.Allowed = false
						tier.Missing = append(tier.Missing, p.label+"/"+v)
						continue
					}
					return nil, err
				}
				if !ok {
					tier.Allowed = false
					tier.Missing = append(tier.Missing, p.label+"/"+v)
				}
			}
		}
		return tier, nil
	}

	if profile == PermProfileAll || profile == PermProfileRead {
		tier, err := runTier(readProbes)
		if err != nil {
			cp.Error = err.Error()
			cp.TimedOut = errors.Is(err, context.DeadlineExceeded)
			return cp
		}
		cp.Read = tier
		cp.Missing = append(cp.Missing, tier.Missing...)
	}

	if profile == PermProfileAll || profile == PermProfileDebug {
		tier, err := runTier(debugProbes)
		if err != nil {
			cp.Error = err.Error()
			cp.TimedOut = errors.Is(err, context.DeadlineExceeded)
			return cp
		}
		cp.Debug = tier
		cp.Missing = append(cp.Missing, tier.Missing...)
	}

	if profile == PermProfileAll || profile == PermProfileRemediate {
		tier, err := runTier(remediateProbes)
		if err != nil {
			cp.Error = err.Error()
			cp.TimedOut = errors.Is(err, context.DeadlineExceeded)
			return cp
		}
		cp.Remediate = tier
		cp.Missing = append(cp.Missing, tier.Missing...)
	}

	if profile == PermProfileAll || profile == PermProfileTelemetry {
		tier := checkTelemetryTier(ctx, sess, opts.TelemetryCheck)
		cp.Telemetry = tier
		cp.Missing = append(cp.Missing, tier.Missing...)
	}

	return cp
}

func checkTelemetryTier(
	ctx context.Context,
	sess *Session,
	override func(ctx context.Context, sess *Session) (bool, string, error),
) *PermTier {
	if override != nil {
		ok, detail, err := override(ctx, sess)
		if err != nil {
			return &PermTier{
				Allowed: false,
				Missing: []string{"telemetry/promql"},
				Detail:  err.Error(),
			}
		}
		if !ok {
			return &PermTier{
				Allowed: false,
				Missing: []string{"telemetry/promql"},
				Detail:  detail,
			}
		}
		return &PermTier{
			Allowed: true,
			Detail:  detail,
		}
	}

	conn := sess.Conn()
	if conn == nil {
		return &PermTier{
			Allowed: false,
			Missing: []string{"telemetry/promql"},
			Detail:  "not connected",
		}
	}

	ms := client.DialMetrics(conn)
	upQuery := "up"
	if spec := ms.Spec(); spec != nil {
		if scope := strings.TrimSpace(spec.Matchers); scope != "" {
			upQuery = "up{" + scope + "}"
		}
	}
	_, err := ms.Query(ctx, upQuery)
	st := ms.Status()
	if err != nil {
		detail := err.Error()
		if errors.Is(err, client.ErrNoQuerySource) {
			detail = "no PromQL/GMP source configured"
		}
		return &PermTier{
			Allowed: false,
			Missing: []string{"telemetry/promql"},
			Detail:  detail,
		}
	}

	return &PermTier{
		Allowed: true,
		Detail:  st.Short(),
	}
}

func groupClusterPerms(clusters []ClusterPerms) []PermGroup {
	type groupKey struct {
		label   string
		missing string
		err     string
	}
	byKey := make(map[groupKey]*PermGroup)
	order := make([]groupKey, 0)

	for _, cp := range clusters {
		label := cp.TierLabel()
		k := groupKey{
			label:   label,
			missing: strings.Join(cp.Missing, ","),
			err:     cp.Error,
		}
		g, ok := byKey[k]
		if !ok {
			var missingCopy []string
			if len(cp.Missing) > 0 {
				missingCopy = append([]string(nil), cp.Missing...)
			}
			g = &PermGroup{
				Label:   label,
				Missing: missingCopy,
				Error:   cp.Error,
			}
			byKey[k] = g
			order = append(order, k)
		}
		g.Clusters = append(g.Clusters, cp.Cluster)
	}

	groups := make([]PermGroup, 0, len(order))
	for _, k := range order {
		groups = append(groups, *byKey[k])
	}

	slices.SortFunc(groups, func(a, b PermGroup) int {
		if len(a.Clusters) != len(b.Clusters) {
			return len(b.Clusters) - len(a.Clusters) // largest group first
		}
		if c := strings.Compare(a.Label, b.Label); c != 0 {
			return c
		}
		if c := strings.Compare(strings.Join(a.Missing, ","), strings.Join(b.Missing, ",")); c != 0 {
			return c
		}
		return strings.Compare(a.Error, b.Error)
	})

	return groups
}

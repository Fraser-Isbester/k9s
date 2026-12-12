// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fleet

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func makeTestSessions(n int) []*Session {
	out := make([]*Session, n)
	for i := range n {
		name := fmt.Sprintf("cluster-%03d", i+1)
		out[i] = newSession(ClusterName(name), name, "", 1, nil)
	}
	return out
}

func TestParsePermProfile(t *testing.T) {
	p, err := ParsePermProfile("")
	require.NoError(t, err)
	assert.Equal(t, PermProfileAll, p)

	for _, want := range []PermProfile{
		PermProfileAll,
		PermProfileRead,
		PermProfileDebug,
		PermProfileRemediate,
		PermProfileTelemetry,
	} {
		got, perr := ParsePermProfile(string(want))
		require.NoError(t, perr)
		assert.Equal(t, want, got)
	}

	_, err = ParsePermProfile("invalid")
	require.Error(t, err)
}

func TestCheckPermissions100ClusterGrouping(t *testing.T) {
	sessions := makeTestSessions(100)

	report := CheckPermissions(context.Background(), nil, &PermOptions{
		Sessions:    sessions,
		Namespace:   "prod",
		Profile:     PermProfileAll,
		Concurrency: 16,
		Timeout:     5 * time.Second,
		CanI: func(_ context.Context, sess *Session, ns string, gvr *client.GVR, verb string) (bool, error) {
			name := string(sess.Name())
			// Clusters 099 and 100 fail with API error.
			if name == "cluster-099" || name == "cluster-100" {
				return false, errors.New("api server unreachable")
			}
			// Clusters 093..098 lack deployments/patch and pods/delete.
			if name >= "cluster-093" && name <= "cluster-098" {
				if gvr.String() == client.DpGVR.String() && verb == "patch" {
					return false, client.ErrAccessDenied
				}
				if gvr.String() == client.PodGVR.String() && verb == "delete" {
					return false, nil
				}
			}
			// Verify nodes are checked cluster-scoped while pods use "prod".
			if gvr.String() == client.NodeGVR.String() {
				assert.Equal(t, client.ClusterScope, ns)
			} else {
				assert.Equal(t, "prod", ns)
			}
			return true, nil
		},
		TelemetryCheck: func(_ context.Context, _ *Session) (bool, string, error) {
			return true, "gmp", nil
		},
	})

	assert.Equal(t, 100, report.Total)
	assert.Equal(t, PermProfileAll, report.Profile)
	assert.Equal(t, "prod", report.Namespace)
	require.Len(t, report.Clusters, 100)
	require.Len(t, report.Groups, 3)

	// Group 0: 92 FULL
	assert.Equal(t, "FULL", report.Groups[0].Label)
	assert.Len(t, report.Groups[0].Clusters, 92)
	assert.Empty(t, report.Groups[0].Missing)

	// Group 1: 6 READ+DEBUG+TELEMETRY only (missing deployments/patch, pods/delete)
	assert.Equal(t, "READ+DEBUG+TELEMETRY only", report.Groups[1].Label)
	assert.Len(t, report.Groups[1].Clusters, 6)
	assert.Equal(t, []string{"deployments/patch", "pods/delete"}, report.Groups[1].Missing)

	// Group 2: 2 ERROR
	assert.Equal(t, "ERROR", report.Groups[2].Label)
	assert.Len(t, report.Groups[2].Clusters, 2)
	assert.Equal(t, "api server unreachable", report.Groups[2].Error)

	summary := report.Summary()
	assert.Contains(t, summary, "92/100 clusters: FULL")
	assert.Contains(t, summary, "6/100 clusters: READ+DEBUG+TELEMETRY only (missing: deployments/patch, pods/delete)")
	assert.Contains(t, summary, "2/100 clusters: ERROR (api server unreachable)")
}

func TestCheckPermissionsProfileFiltering(t *testing.T) {
	sessions := makeTestSessions(2)

	t.Run("read only", func(t *testing.T) {
		report := CheckPermissions(context.Background(), nil, &PermOptions{
			Sessions: sessions,
			Profile:  PermProfileRead,
			CanI: func(_ context.Context, _ *Session, _ string, _ *client.GVR, _ string) (bool, error) {
				return true, nil
			},
			TelemetryCheck: func(_ context.Context, _ *Session) (bool, string, error) {
				t.Fatal("telemetry should not run for read profile")
				return false, "", nil
			},
		})
		require.Len(t, report.Clusters, 2)
		for i := range report.Clusters {
			c := &report.Clusters[i]
			require.NotNil(t, c.Read)
			assert.True(t, c.Read.Allowed)
			assert.Nil(t, c.Debug)
			assert.Nil(t, c.Remediate)
			assert.Nil(t, c.Telemetry)
		}
		assert.Equal(t, "2/2 clusters: FULL", report.Summary())
	})

	t.Run("debug partial denial", func(t *testing.T) {
		report := CheckPermissions(context.Background(), nil, &PermOptions{
			Sessions: sessions,
			Profile:  PermProfileDebug,
			CanI: func(_ context.Context, _ *Session, _ string, gvr *client.GVR, _ string) (bool, error) {
				if gvr.SubResource() == "exec" {
					return false, client.ErrAccessDenied
				}
				return true, nil
			},
		})
		require.Len(t, report.Clusters, 2)
		for i := range report.Clusters {
			c := &report.Clusters[i]
			assert.Nil(t, c.Read)
			require.NotNil(t, c.Debug)
			assert.False(t, c.Debug.Allowed)
			assert.Equal(t, []string{"pods/exec/create"}, c.Debug.Missing)
			assert.Nil(t, c.Remediate)
			assert.Nil(t, c.Telemetry)
		}
		assert.Equal(t, "2/2 clusters: NONE (missing: pods/exec/create)", report.Summary())
	})

	t.Run("telemetry only", func(t *testing.T) {
		report := CheckPermissions(context.Background(), nil, &PermOptions{
			Sessions: sessions,
			Profile:  PermProfileTelemetry,
			CanI: func(_ context.Context, _ *Session, _ string, _ *client.GVR, _ string) (bool, error) {
				t.Fatal("CanI should not run for telemetry profile")
				return false, nil
			},
			TelemetryCheck: func(_ context.Context, sess *Session) (bool, string, error) {
				if sess.Name() == "cluster-001" {
					return true, "gmp", nil
				}
				return false, "no PromQL source", nil
			},
		})
		require.Len(t, report.Clusters, 2)
		assert.True(t, report.Clusters[0].Telemetry.Allowed)
		assert.False(t, report.Clusters[1].Telemetry.Allowed)
		assert.Contains(t, report.Summary(), "1/2 clusters: FULL")
		assert.Contains(t, report.Summary(), "1/2 clusters: NONE (missing: telemetry/promql)")
	})
}

func TestCheckPermissionsEmptyFleet(t *testing.T) {
	report := CheckPermissions(context.Background(), nil, &PermOptions{})
	assert.Equal(t, 0, report.Total)
	assert.Equal(t, "0/0 clusters: no clusters checked", report.Summary())
}

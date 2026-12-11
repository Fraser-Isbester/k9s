// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client_test

import (
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/client/prom"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestParseGKE(t *testing.T) {
	uu := map[string]struct {
		name string
		want client.GKERef
		ok   bool
	}{
		"zonal":          {name: "gke_acme-prod_us-central1-a_apps-1", want: client.GKERef{Project: "acme-prod", Location: "us-central1-a", Cluster: "apps-1"}, ok: true},
		"regional":       {name: "gke_acme-prod_europe-west4_apps-cluster-2", want: client.GKERef{Project: "acme-prod", Location: "europe-west4", Cluster: "apps-cluster-2"}, ok: true},
		"scoped":         {name: "gke_example.com:proj_us-east1_c", want: client.GKERef{Project: "example.com:proj", Location: "us-east1", Cluster: "c"}, ok: true},
		"empty":          {name: ""},
		"renamed":        {name: "prod-apps"},
		"three":          {name: "gke_proj_us-east1"},
		"five":           {name: "gke_proj_us-east1_c_extra"},
		"no prefix":      {name: "eks_proj_us-east1_c"},
		"no gke":         {name: "proj_us-east1_c_d"},
		"blank project":  {name: "gke__us-east1_c"},
		"blank location": {name: "gke_proj__c"},
		"blank cluster":  {name: "gke_proj_us-east1_"},
		"quote":          {name: `gke_proj_us-east1_c"d`},
		"space":          {name: "gke_proj_us-east1_c d"},
		"comma":          {name: "gke_proj_us-east1_c,d"},
		"slash":          {name: "gke_proj_us-east1_c/d"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			got, ok := client.ParseGKE(u.name)
			assert.Equal(t, u.ok, ok)
			assert.Equal(t, u.want, got)
		})
	}
}

func TestGKEOf(t *testing.T) {
	gke := "gke_acme_us-east1_apps"
	other := "gke_other_eu-west1_beta"
	uu := map[string]struct {
		cluster, context string
		want             client.GKERef
		ok               bool
	}{
		"both":                {cluster: gke, context: other, want: client.GKERef{Project: "acme", Location: "us-east1", Cluster: "apps"}, ok: true},
		"renamed context":     {cluster: gke, context: "prod", want: client.GKERef{Project: "acme", Location: "us-east1", Cluster: "apps"}, ok: true},
		"renamed cluster":     {cluster: "prod", context: other, want: client.GKERef{Project: "other", Location: "eu-west1", Cluster: "beta"}, ok: true},
		"neither":             {cluster: "prod", context: "dev"},
		"nothing":             {},
		"cluster not a gke's": {cluster: "gke_a_b", context: "gke_a_b"},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			got, ok := client.GKEOf(u.cluster, u.context)
			assert.Equal(t, u.ok, ok)
			assert.Equal(t, u.want, got)
		})
	}
}

func TestGKERefMatchers(t *testing.T) {
	r := client.GKERef{Project: "acme", Location: "us-east1", Cluster: "apps"}

	assert.Equal(t, `cluster="apps",location="us-east1",project_id="acme"`, r.Matchers())
	require.NoError(t, prom.ValidMatchers(r.Matchers()))
	assert.Equal(t, "acme/us-east1/apps", r.String())
}

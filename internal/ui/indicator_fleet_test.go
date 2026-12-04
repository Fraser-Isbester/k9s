// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui

import (
	"testing"

	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
)

func TestIdentity(t *testing.T) {
	members := []model.FleetMember{
		{Name: "a", Health: fleet.Ready},
		{Name: "b", Health: fleet.Failed},
		{Name: "c", Health: fleet.Ready},
	}

	uu := map[string]struct {
		meta *model.ClusterMeta
		e    string
	}{
		"single": {
			meta: &model.ClusterMeta{Context: "ctx", Cluster: "cl", K8sVer: "v1.30.1"},
			e:    "ctx:cl:v1.30.1",
		},
		"named": {
			meta: &model.ClusterMeta{Context: "a", Fleet: &model.FleetMeta{Name: "prod", Members: members}},
			e:    "prod ⎈2/3",
		},
		"adhoc": {
			meta: &model.ClusterMeta{Fleet: &model.FleetMeta{Members: members[:2]}},
			e:    "ad-hoc ⎈1/2",
		},
	}

	for k, u := range uu {
		t.Run(k, func(t *testing.T) {
			assert.Equal(t, u.e, identity(u.meta))
		})
	}
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model_test

import (
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/stretchr/testify/assert"
)

// Tables k9s makes up are never merged across clusters.
func TestFleetFansOutClusterResourcesOnly(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	ctx := e.ctx()

	for _, gvr := range []*client.GVR{
		client.PodGVR, client.NodeGVR, client.NsGVR, client.DpGVR, client.CrdGVR,
		client.CrGVR, client.EvGVR, widgetGVR,
	} {
		t.Run("merged "+gvr.String(), func(t *testing.T) {
			assert.True(t, e.table(gvr).FansOut(ctx))
		})
	}

	for _, gvr := range []*client.GVR{
		client.WkGVR, client.RefGVR, client.DirGVR, client.PuGVR, client.HmGVR,
		client.HmhGVR, client.CoGVR, client.ScnGVR, client.CtGVR, client.SdGVR,
		client.RbacGVR, client.PolGVR, client.UsrGVR, client.GrpGVR, client.PfGVR,
		client.BeGVR, client.AliGVR, client.XGVR,
	} {
		t.Run("not merged "+gvr.String(), func(t *testing.T) {
			ta := e.table(gvr)
			assert.False(t, ta.FansOut(ctx))
			assert.Nil(t, ta.ClusterStatuses())
		})
	}
}

func TestFleetSingleInstanceIsNotMerged(t *testing.T) {
	e := newFanEnv(t, "east", "west")
	ta := e.table(client.PodGVR)
	ta.SetInstance("default/web")
	assert.False(t, ta.FansOut(e.ctx()))
}

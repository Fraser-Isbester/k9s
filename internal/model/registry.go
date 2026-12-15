// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/gpu"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/k9s/internal/render"
	"github.com/derailed/k9s/internal/render/helm"
)

// registry tracks resources metadata as constructors. Entries must only be
// read via lookupMeta so every caller gets fresh DAO/renderer instances.
// BOZO!! Break up deps and merge into single registrar.
var registry = map[*client.GVR]resourceCtors{
	// Custom...
	client.WkGVR: {
		DAO:      newDAO[dao.Workload],
		Renderer: newRenderer[render.Workload],
	},
	client.HmGVR: {
		DAO:      newDAO[dao.HelmChart],
		Renderer: newRenderer[helm.Chart],
	},
	client.HmhGVR: {
		DAO:      newDAO[dao.HelmHistory],
		Renderer: newRenderer[helm.History],
	},
	client.CoGVR: {
		DAO:      newDAO[dao.Container],
		Renderer: newRenderer[render.Container],
	},
	client.CtGVR: {
		DAO:      newDAO[dao.Context],
		Renderer: newRenderer[render.Context],
	},
	client.FlGVR: {
		DAO:      newDAO[dao.Fleets],
		Renderer: newRenderer[render.Fleet],
	},
	client.RbacGVR: {
		DAO:      newDAO[dao.Rbac],
		Renderer: newRenderer[render.Rbac],
	},
	client.PolGVR: {
		DAO:      newDAO[dao.Policy],
		Renderer: newRenderer[render.Policy],
	},
	client.UsrGVR: {
		DAO:      newDAO[dao.Subject],
		Renderer: newRenderer[render.Subject],
	},
	client.GrpGVR: {
		DAO:      newDAO[dao.Subject],
		Renderer: newRenderer[render.Subject],
	},
	client.PfGVR: {
		DAO:      newDAO[dao.PortForward],
		Renderer: newRenderer[render.PortForward],
	},
	client.AliGVR: {
		DAO:      newDAO[dao.Alias],
		Renderer: newRenderer[render.Alias],
	},
	client.MeshGVR: {
		DAO:      newDAO[istio.Mesh],
		Renderer: newRenderer[render.Mesh],
	},
	client.DriftGVR: {
		DAO:      newDAO[istio.Drift],
		Renderer: newRenderer[render.Drift],
	},
	client.TrafficGVR: {
		DAO:      newDAO[istio.Traffic],
		Renderer: newRenderer[render.Traffic],
	},
	client.GpuGVR: {
		DAO:      newDAO[gpu.Devices],
		Renderer: newRenderer[render.GPU],
	},
	client.WatchGVR: {
		DAO:      newDAO[dao.Watches],
		Renderer: newRenderer[render.Watch],
	},
	client.PermGVR: {
		DAO:      newDAO[dao.Perms],
		Renderer: newRenderer[render.Perm],
	},
	client.AgentGVR: {
		DAO:      newDAO[dao.Agents],
		Renderer: newRenderer[render.Agent],
	},

	// Discovery...
	client.EpsGVR: {
		Renderer: render.NewSpecRendererFunc("eps"),
	},

	// Core...
	client.EpGVR: {
		Renderer: render.NewSpecRendererFunc("ep"),
	},
	client.PodGVR: {
		DAO:      newDAO[dao.Pod],
		Renderer: func() model1.Renderer { return render.NewPod() },
	},
	client.NsGVR: {
		DAO:      newDAO[dao.Namespace],
		Renderer: newRenderer[render.Namespace],
	},
	client.SecGVR: {
		DAO:      newDAO[dao.Secret],
		Renderer: newRenderer[render.Secret],
	},
	client.CmGVR: {
		DAO:      newDAO[dao.ConfigMap],
		Renderer: render.NewSpecRendererFunc("cm"),
	},
	client.NodeGVR: {
		DAO:      newDAO[dao.Node],
		Renderer: newRenderer[render.Node],
	},
	client.SvcGVR: {
		DAO:      newDAO[dao.Service],
		Renderer: newRenderer[render.Service],
	},
	client.SaGVR: {
		Renderer: render.NewSpecRendererFunc("sa"),
	},
	client.PvGVR: {
		Renderer: newRenderer[render.PersistentVolume],
	},
	client.PvcGVR: {
		Renderer: newRenderer[render.PersistentVolumeClaim],
	},
	client.EvGVR: {
		DAO:      newDAO[dao.Table],
		Renderer: newRenderer[render.Event],
	},

	// Apps...
	client.DpGVR: {
		DAO:      newDAO[dao.Deployment],
		Renderer: newRenderer[render.Deployment],
	},
	client.RsGVR: {
		Renderer: newRenderer[render.ReplicaSet],
	},
	client.StsGVR: {
		DAO:      newDAO[dao.StatefulSet],
		Renderer: newRenderer[render.StatefulSet],
	},
	client.DsGVR: {
		DAO:      newDAO[dao.DaemonSet],
		Renderer: newRenderer[render.DaemonSet],
	},

	// Extensions...
	client.NpGVR: {
		Renderer: newRenderer[render.NetworkPolicy],
	},

	// Batch...
	client.CjGVR: {
		DAO:      newDAO[dao.CronJob],
		Renderer: newRenderer[render.CronJob],
	},
	client.JobGVR: {
		DAO:      newDAO[dao.Job],
		Renderer: newRenderer[render.Job],
	},

	// CRDs...
	client.CrdGVR: {
		DAO:      newDAO[dao.CustomResourceDefinition],
		Renderer: newRenderer[render.CustomResourceDefinition],
	},

	// Storage...
	client.ScGVR: {
		Renderer: render.NewSpecRendererFunc("sc"),
	},

	// Policy...
	client.PdbGVR: {
		Renderer: render.NewSpecRendererFunc("pdb"),
	},

	// RBAC...
	client.CrGVR: {
		DAO:      newDAO[dao.Rbac],
		Renderer: render.NewSpecRendererFunc("cr"),
	},
	client.CrbGVR: {
		Renderer: render.NewSpecRendererFunc("crb"),
	},
	client.RoGVR: {
		Renderer: render.NewSpecRendererFunc("ro"),
	},
	client.RobGVR: {
		Renderer: render.NewSpecRendererFunc("rob"),
	},
}

// resourceCtors holds constructors for the pieces of a resource's metadata.
type resourceCtors struct {
	DAO      func() dao.Accessor
	Renderer func() model1.Renderer
}

func newDAO[T any, PT interface {
	*T
	dao.Accessor
}]() dao.Accessor {
	return PT(new(T))
}

func newRenderer[T any, PT interface {
	*T
	model1.Renderer
}]() model1.Renderer {
	return PT(new(T))
}

// lookupMeta returns a freshly built ResourceMeta for a registered resource.
// Instances are never shared between callers.
func lookupMeta(gvr *client.GVR) (ResourceMeta, bool) {
	c, ok := registry[gvr]
	if !ok {
		return ResourceMeta{}, false
	}
	var m ResourceMeta
	if c.DAO != nil {
		m.DAO = c.DAO()
	}
	if c.Renderer != nil {
		m.Renderer = c.Renderer()
	}

	return m, true
}

// NewRenderer returns a fresh renderer for a registered resource.
func NewRenderer(gvr *client.GVR) (model1.Renderer, bool) {
	m, ok := lookupMeta(gvr)
	if !ok || m.Renderer == nil {
		return nil, false
	}

	return m.Renderer, true
}

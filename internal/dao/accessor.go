package dao

import (
	"log/slog"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/slogs"
)

// accessors maps a resource to a constructor. Every lookup builds a fresh
// instance so that no accessor is ever shared between callers.
var accessors = Accessors{
	client.WkGVR:  newAccessor[Workload],
	client.CtGVR:  newAccessor[Context],
	client.CoGVR:  newAccessor[Container],
	client.ScnGVR: newAccessor[ImageScan],
	client.SdGVR:  newAccessor[ScreenDump],
	client.BeGVR:  newAccessor[Benchmark],
	client.PfGVR:  newAccessor[PortForward],
	client.DirGVR: newAccessor[Dir],

	client.SvcGVR:  newAccessor[Service],
	client.PodGVR:  newAccessor[Pod],
	client.NodeGVR: newAccessor[Node],
	client.NsGVR:   newAccessor[Namespace],
	client.CmGVR:   newAccessor[ConfigMap],
	client.SecGVR:  newAccessor[Secret],

	client.DpGVR:  newAccessor[Deployment],
	client.DsGVR:  newAccessor[DaemonSet],
	client.StsGVR: newAccessor[StatefulSet],
	client.RsGVR:  newAccessor[ReplicaSet],

	client.CjGVR:  newAccessor[CronJob],
	client.JobGVR: newAccessor[Job],

	client.HmGVR:  newAccessor[HelmChart],
	client.HmhGVR: newAccessor[HelmHistory],

	client.CrdGVR: newAccessor[CustomResourceDefinition],
}

// Accessors represents a collection of dao accessor constructors.
type Accessors map[*client.GVR]func() Accessor

// newAccessor returns a constructor for a fresh accessor of type T.
func newAccessor[T any, PT interface {
	*T
	Accessor
}]() Accessor {
	return PT(new(T))
}

// AccessorFor returns a client accessor for a resource if registered.
// Otherwise it returns a generic accessor.
// Customize here for non resource types or types with metrics or logs.
func AccessorFor(f Factory, gvr *client.GVR) (Accessor, error) {
	var r Accessor
	if fn, ok := accessors[gvr]; ok {
		r = fn()
	} else {
		r = new(Scaler)
		slog.Debug("No DAO registry entry. Using generics!", slogs.GVR, gvr)
	}
	r.Init(f, gvr)

	return r, nil
}

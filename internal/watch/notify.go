// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"fmt"
	"strings"
	"sync"

	"github.com/derailed/k9s/internal/client"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/cache"
)

// EventType describes the kind of change observed on a Kubernetes object.
type EventType uint8

const (
	EventAdd EventType = iota
	EventUpdate
	EventDelete
)

// String returns a human-readable event name.
func (e EventType) String() string {
	switch e {
	case EventAdd:
		return "add"
	case EventUpdate:
		return "update"
	case EventDelete:
		return "delete"
	default:
		return "unknown"
	}
}

// ObjectEvent carries a single informer delta: the event type, the object's
// cache key ("ns/name" or "name"), and the changed runtime.Object.
type ObjectEvent struct {
	Type   EventType
	Key    string
	Object runtime.Object
}

// SubscribeEvents calls fn with an ObjectEvent for every object of gvr in ns
// that is added, updated (its resource version differs), or deleted, as seen
// by the informer List reads from. An informer that already holds objects
// reports them as EventAdd. When backed by a cluster-scoped informer, events
// are filtered in-memory to ns. fn runs on a goroutine of its own and must not
// block. Calling cancel stops the notifications, once or more.
func (f *Factory) SubscribeEvents(gvr *client.GVR, ns string, fn func(ObjectEvent)) (cancel func(), err error) {
	if client.IsAllNamespace(ns) {
		ns = client.BlankNamespace
	}
	inf, err := f.CanForResource(ns, gvr, client.ListAccess)
	if err != nil {
		return nil, err
	}
	if inf == nil {
		return nil, fmt.Errorf("no informer for %s", gvr)
	}

	// Objects that live in no namespace are not to be told apart by one.
	filterNS := ns
	if gvr == client.NsGVR || client.IsClusterWide(ns) {
		filterNS = client.BlankNamespace
	}

	emit := func(typ EventType, o any) {
		key, obj, ok := extractObjectEvent(o, filterNS)
		if !ok {
			return
		}
		fn(ObjectEvent{
			Type:   typ,
			Key:    key,
			Object: obj,
		})
	}

	reg, err := inf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			emit(EventAdd, obj)
		},
		UpdateFunc: func(oldObj, newObj any) {
			if !sameVersion(oldObj, newObj) {
				emit(EventUpdate, newObj)
			}
		},
		DeleteFunc: func(obj any) {
			emit(EventDelete, obj)
		},
	})
	if err != nil {
		return nil, err
	}

	f.subs.Add(1)
	var once sync.Once

	return func() {
		once.Do(func() {
			f.subs.Add(-1)
			_ = inf.Informer().RemoveEventHandler(reg)
		})
	}, nil
}

// Subscribe calls fn with the key of every object of gvr in ns that is added,
// changed (its resource version differs) or deleted, as seen by the informer
// List reads from. An informer that already holds objects reports them as
// added. fn runs on a goroutine of its own and must not block. Calling cancel
// stops the notifications, once or more.
func (f *Factory) Subscribe(gvr *client.GVR, ns string, fn func(key string)) (cancel func(), err error) {
	return f.SubscribeEvents(gvr, ns, func(ev ObjectEvent) {
		fn(ev.Key)
	})
}

// extractObjectEvent unwraps any tombstone, computes the cache key, applies
// optional in-memory namespace filtering, and extracts the runtime.Object.
func extractObjectEvent(o any, filterNS string) (string, runtime.Object, bool) {
	key, err := cache.DeletionHandlingMetaNamespaceKeyFunc(o)
	if err != nil {
		return "", nil, false
	}

	obj := o
	if tombstone, ok := o.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}

	if filterNS != client.BlankNamespace {
		if acc, accErr := meta.Accessor(obj); accErr == nil {
			if acc.GetNamespace() != filterNS {
				return "", nil, false
			}
		} else if !strings.HasPrefix(key, filterNS+"/") {
			return "", nil, false
		}
	}

	ro, _ := obj.(runtime.Object)
	return key, ro, true
}

// Generation changes every time the factory terminates its informers: the
// subscriptions made before are gone with them.
func (f *Factory) Generation() uint64 {
	return f.gen.Load()
}

// Subscriptions returns the number of live subscriptions.
func (f *Factory) Subscriptions() int {
	return int(f.subs.Load())
}

// sameVersion tells if an update is a resync: the same version of the object.
func sameVersion(a, b any) bool {
	ao, err := meta.Accessor(a)
	if err != nil {
		return false
	}
	bo, err := meta.Accessor(b)
	if err != nil {
		return false
	}

	return ao.GetResourceVersion() != "" && ao.GetResourceVersion() == bo.GetResourceVersion()
}

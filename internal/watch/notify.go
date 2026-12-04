// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"fmt"
	"sync"

	"github.com/derailed/k9s/internal/client"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/client-go/tools/cache"
)

// Subscribe calls fn with the key of every object of gvr in ns that is added,
// changed (its resource version differs) or deleted, as seen by the informer
// List reads from. An informer that already holds objects reports them as
// added. fn runs on a goroutine of its own and must not block. Calling cancel
// stops the notifications, once or more.
func (f *Factory) Subscribe(gvr *client.GVR, ns string, fn func(key string)) (cancel func(), err error) {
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

	notify := func(o any) {
		if key, kerr := cache.DeletionHandlingMetaNamespaceKeyFunc(o); kerr == nil {
			fn(key)
		}
	}
	reg, err := inf.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: notify,
		UpdateFunc: func(oldObj, newObj any) {
			if !sameVersion(oldObj, newObj) {
				notify(newObj)
			}
		},
		DeleteFunc: notify,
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

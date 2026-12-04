// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package watch

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/derailed/k9s/internal/client"
	"k8s.io/client-go/metadata"
	"k8s.io/client-go/metadata/metadatainformer"
	"k8s.io/client-go/tools/cache"
)

// metaWatch is a watch of the metadata of a resource, shared by the
// subscriptions to it. It lives as long as one of them does, and is never
// started for anything that is not subscribed to.
type metaWatch struct {
	inf  cache.SharedIndexInformer
	stop chan struct{}
	refs int
}

// SubscribeMeta calls fn with the key of every object of gvr in ns that is
// added, changed or deleted, as seen by a watch of the metadata of the
// resource: what it costs does not grow with the size of the objects, and
// nothing else reads from it. Unlike Subscribe it does not report the objects
// that exist when it starts: synced tells when the watch knows all of them,
// and from then on every change is reported. fn is also called, once, with an
// empty key when that happens. fn runs on a goroutine of its own and must not
// block. Calling cancel stops the notifications and, with the last of them,
// the watch.
func (f *Factory) SubscribeMeta(gvr *client.GVR, ns string, fn func(key string)) (cancel func(), synced func() bool, err error) {
	if client.IsAllNamespace(ns) {
		ns = client.BlankNamespace
	}
	auth, err := f.Client().CanI(ns, gvr, "", client.MonitorAccess)
	if err != nil {
		return nil, nil, err
	}
	if !auth {
		return nil, nil, fmt.Errorf("%v access denied on resource %q:%q", client.MonitorAccess, ns, gvr)
	}
	w, release, err := f.acquireMeta(ns, gvr)
	if err != nil {
		return nil, nil, err
	}

	// The handler has been told of the objects that exist only once its
	// registration says so, and what it is told before is not reported.
	var regp atomic.Pointer[cache.ResourceEventHandlerRegistration]
	synced = func() bool {
		r := regp.Load()

		return r != nil && (*r).HasSynced()
	}
	notify := func(o any) {
		if !synced() {
			return
		}
		if key, kerr := cache.DeletionHandlingMetaNamespaceKeyFunc(o); kerr == nil {
			fn(key)
		}
	}
	reg, err := w.inf.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: notify,
		UpdateFunc: func(oldObj, newObj any) {
			if !sameVersion(oldObj, newObj) {
				notify(newObj)
			}
		},
		DeleteFunc: notify,
	})
	if err != nil {
		release()
		return nil, nil, err
	}
	regp.Store(&reg)

	done := make(chan struct{})
	go func() {
		if cache.WaitForCacheSync(done, reg.HasSynced) {
			fn("")
		}
	}()

	f.subs.Add(1)
	var once sync.Once

	return func() {
		once.Do(func() {
			close(done)
			f.subs.Add(-1)
			_ = w.inf.RemoveEventHandler(reg)
			release()
		})
	}, synced, nil
}

// acquireMeta returns the watch of the metadata of a resource, starting it if
// no one holds it, and what gives it back.
func (f *Factory) acquireMeta(ns string, gvr *client.GVR) (w *metaWatch, release func(), err error) {
	key := ns + "|" + gvr.String()

	f.mmx.Lock()
	defer f.mmx.Unlock()
	w, ok := f.metas[key]
	if !ok {
		cfg, err := f.client.RestConfig()
		if err != nil {
			return nil, nil, err
		}
		clt, err := metadata.NewForConfig(cfg)
		if err != nil {
			return nil, nil, err
		}
		w = &metaWatch{
			inf:  metadatainformer.NewFilteredMetadataInformer(clt, gvr.GVR(), ns, 0, cache.Indexers{}, nil).Informer(),
			stop: make(chan struct{}),
		}
		if f.metas == nil {
			f.metas = make(map[string]*metaWatch)
		}
		f.metas[key] = w
		go w.inf.Run(w.stop)
	}
	w.refs++

	return w, func() {
		f.mmx.Lock()
		defer f.mmx.Unlock()
		if f.metas[key] != w {
			return
		}
		w.refs--
		if w.refs == 0 {
			close(w.stop)
			delete(f.metas, key)
		}
	}, nil
}

// stopMetas stops every watch of metadata. The subscriptions to them go
// silent: Generation tells they are gone.
func (f *Factory) stopMetas() {
	f.mmx.Lock()
	defer f.mmx.Unlock()

	for k, w := range f.metas {
		close(w.stop)
		delete(f.metas, k)
	}
}

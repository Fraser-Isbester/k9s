// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kwatch "k8s.io/apimachinery/pkg/watch"
)

const watchBuffer = 1024

type watcher struct {
	gvr  schema.GroupVersionResource
	ns   string
	lbl  labels.Selector
	fld  fields.Selector
	ch   chan event
	done chan struct{}
}

func (w *watcher) matches(o *unstructured.Unstructured) bool {
	if w.ns != "" && o.GetNamespace() != w.ns {
		return false
	}

	return matchSelectors(o, w.lbl, w.fld)
}

func matchSelectors(o *unstructured.Unstructured, lbl labels.Selector, fld fields.Selector) bool {
	if !lbl.Matches(labels.Set(o.GetLabels())) {
		return false
	}

	set := fields.Set{"metadata.name": o.GetName(), "metadata.namespace": o.GetNamespace()}
	// Other fields are read from the object when a selector asks for them, as
	// events are selected by involvedObject.name and type.
	for _, req := range fld.Requirements() {
		if _, known := set[req.Field]; known {
			continue
		}
		if v, found, _ := unstructured.NestedString(o.Object, strings.Split(req.Field, ".")...); found {
			set[req.Field] = v
		}
	}

	return fld.Matches(set)
}

// emitLocked records an event and hands it to the matching watchers. A watcher
// that can't keep up is dropped, which makes its client relist.
func (c *Cluster) emitLocked(typ kwatch.EventType, gvr schema.GroupVersionResource, o *unstructured.Unstructured) {
	rv, _ := strconv.ParseInt(o.GetResourceVersion(), 10, 64)
	ev := event{rv: rv, typ: typ, gvr: gvr, obj: o.DeepCopy()}
	c.log = append(c.log, ev)
	for w := range c.watchers {
		if w.gvr != gvr {
			continue
		}
		select {
		case w.ch <- ev:
		default:
			c.dropLocked(w)
		}
	}
}

func (c *Cluster) dropLocked(w *watcher) {
	if _, ok := c.watchers[w]; ok {
		delete(c.watchers, w)
		close(w.done)
	}
}

func (c *Cluster) dropWatchers() {
	c.mx.Lock()
	defer c.mx.Unlock()

	for w := range c.watchers {
		c.dropLocked(w)
	}
}

// serveWatch streams events for a resource. Events newer than the requested
// resourceVersion are replayed first; without one the current objects are sent
// as ADDED events.
func (c *Cluster) serveWatch(w http.ResponseWriter, r *http.Request, gvr schema.GroupVersionResource, ns string, lbl labels.Selector, fld fields.Selector) {
	q := r.URL.Query()
	wt := &watcher{gvr: gvr, ns: ns, lbl: lbl, fld: fld, ch: make(chan event, watchBuffer), done: make(chan struct{})}

	var (
		initial  []event
		endEvent *event
		sendInit = q.Get("sendInitialEvents") == strTrue
	)
	c.mx.Lock()
	if rv := q.Get(keyRV); sendInit || rv == "" || rv == "0" {
		for _, o := range c.listLocked(gvr, ns) {
			initial = append(initial, event{typ: kwatch.Added, gvr: gvr, obj: o})
		}
	} else {
		from, _ := strconv.ParseInt(rv, 10, 64)
		for _, ev := range c.log {
			if ev.gvr == gvr && ev.rv > from {
				initial = append(initial, ev)
			}
		}
	}
	if sendInit {
		// Streaming lists are terminated by a bookmark carrying the list's version.
		endEvent = &event{typ: kwatch.Bookmark, gvr: gvr, obj: &unstructured.Unstructured{Object: map[string]any{
			keyAPIVersion: gvr.GroupVersion().String(),
			keyKind:       c.kindLocked(gvr),
			keyMetadata: map[string]any{
				keyRV:         strconv.FormatInt(c.rv, 10),
				"annotations": map[string]any{"k8s.io/initial-events-end": "true"},
			},
		}}}
	}
	c.watchers[wt] = struct{}{}
	c.mx.Unlock()
	defer func() {
		c.mx.Lock()
		delete(c.watchers, wt)
		c.mx.Unlock()
	}()

	var timeout <-chan time.Time
	if s, _ := strconv.Atoi(q.Get("timeoutSeconds")); s > 0 {
		timer := time.NewTimer(time.Duration(s) * time.Second)
		defer timer.Stop()
		timeout = timer.C
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	fl, _ := w.(http.Flusher)
	if fl != nil {
		fl.Flush()
	}
	enc := json.NewEncoder(w)
	metaOnly := wantsMetadata(r)
	send := func(ev event) bool {
		if ev.typ != kwatch.Bookmark && !wt.matches(ev.obj) {
			return true
		}
		obj := ev.obj.Object
		if metaOnly {
			obj = partialMetadata(obj)
		}
		if err := enc.Encode(map[string]any{keyType: ev.typ, "object": obj}); err != nil {
			return false
		}
		if fl != nil {
			fl.Flush()
		}

		return true
	}
	for _, ev := range initial {
		if !send(ev) {
			return
		}
	}
	if endEvent != nil && !send(*endEvent) {
		return
	}
	for {
		select {
		case ev := <-wt.ch:
			if !send(ev) {
				return
			}
		case <-wt.done:
			return
		case <-timeout:
			return
		case <-r.Context().Done():
			return
		}
	}
}

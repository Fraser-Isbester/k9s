// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	authorizationv1 "k8s.io/api/authorization/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/duration"
	utiljson "k8s.io/apimachinery/pkg/util/json"
	"k8s.io/apimachinery/pkg/version"
	"k8s.io/client-go/kubernetes/scheme"
)

const (
	patchMerge     = "application/merge-patch+json"
	patchStrategic = "application/strategic-merge-patch+json"
	patchApply     = "application/apply-patch+yaml"
)

// dryRun tells if a write is only to be checked: it answers as it would, but
// leaves the store alone.
func dryRun(r *http.Request) bool {
	return r.URL.Query().Get("dryRun") == "All"
}

// dryRunBody tells if the DeleteOptions of a delete ask for a dry run, which
// clients send in the body.
func dryRunBody(r *http.Request) bool {
	var opts metav1.DeleteOptions
	if body, err := io.ReadAll(r.Body); err == nil && json.Unmarshal(body, &opts) == nil {
		return slices.Contains(opts.DryRun, metav1.DryRunAll)
	}

	return false
}

func (c *Cluster) serve(w http.ResponseWriter, r *http.Request) {
	c.mx.Lock()
	c.reqs = append(c.reqs, Request{Method: r.Method, Path: r.URL.Path, RawQuery: r.URL.RawQuery})
	lat, up := c.latency, c.reachable
	c.mx.Unlock()

	if lat > 0 {
		select {
		case <-time.After(lat):
		case <-r.Context().Done():
			return
		}
	}
	if !up {
		status(w, http.StatusServiceUnavailable, metav1.StatusReasonServiceUnavailable, "cluster "+c.name+" is unreachable")
		return
	}

	segs := strings.Split(strings.Trim(r.URL.Path, "/"), "/")
	if c.serveProxy(w, r, segs) {
		return
	}
	switch {
	case len(segs) == 1 && segs[0] == "version":
		reply(w, http.StatusOK, version.Info{Major: "1", Minor: "30", GitVersion: "v1.30.0", Platform: "linux/amd64"})
	case len(segs) == 1 && segs[0] == keyAPI:
		reply(w, http.StatusOK, metav1.APIVersions{TypeMeta: metav1.TypeMeta{Kind: "APIVersions"}, Versions: []string{verV1}})
	case len(segs) == 1 && segs[0] == "apis":
		c.serveGroups(w)
	case segs[0] == keyAPI && len(segs) >= 2:
		c.serveResource(w, r, schema.GroupVersion{Version: segs[1]}, segs[2:])
	case segs[0] == "apis" && len(segs) >= 3:
		c.serveResource(w, r, schema.GroupVersion{Group: segs[1], Version: segs[2]}, segs[3:])
	default:
		status(w, http.StatusNotFound, metav1.StatusReasonNotFound, "no such path "+r.URL.Path)
	}
}

func (c *Cluster) serveGroups(w http.ResponseWriter) {
	c.mx.Lock()
	defer c.mx.Unlock()

	var (
		list    = metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: verV1}, Groups: []metav1.APIGroup{}}
		indices = map[string]int{}
	)
	for _, gv := range c.groups {
		if gv.Group == "" {
			continue
		}
		v := metav1.GroupVersionForDiscovery{GroupVersion: gv.String(), Version: gv.Version}
		i, ok := indices[gv.Group]
		if !ok {
			indices[gv.Group] = len(list.Groups)
			list.Groups = append(list.Groups, metav1.APIGroup{Name: gv.Group, PreferredVersion: v})
			i = len(list.Groups) - 1
		}
		list.Groups[i].Versions = append(list.Groups[i].Versions, v)
	}
	reply(w, http.StatusOK, list)
}

func (c *Cluster) serveResource(w http.ResponseWriter, r *http.Request, gv schema.GroupVersion, rest []string) {
	if len(rest) == 0 {
		c.serveResourceList(w, gv)
		return
	}
	var ns string
	if rest[0] == "namespaces" && len(rest) >= 3 {
		ns, rest = rest[1], rest[2:]
	}
	var name, sub string
	if len(rest) > 3 {
		status(w, http.StatusNotFound, metav1.StatusReasonNotFound, "unsupported path "+r.URL.Path)
		return
	}
	if len(rest) >= 2 {
		name = rest[1]
	}
	if len(rest) == 3 {
		sub = rest[2]
	}

	c.mx.Lock()
	res, ok := c.lookupLocked(gv, rest[0])
	c.mx.Unlock()
	if !ok {
		status(w, http.StatusNotFound, metav1.StatusReasonNotFound, fmt.Sprintf("resource %s in %s not found", rest[0], gv))
		return
	}
	gvr := gv.WithResource(res.Name)
	c.mx.Lock()
	_, forbidden := c.forbidden[res.Name]
	c.mx.Unlock()
	if forbidden && r.Method == http.MethodGet {
		status(w, http.StatusForbidden, metav1.StatusReasonForbidden, fmt.Sprintf("%s is forbidden", res.Name))
		return
	}
	if sub != "" {
		c.serveSub(w, r, gvr, ns, name, sub)
		return
	}

	switch r.Method {
	case http.MethodPost:
		if res.Name == "selfsubjectaccessreviews" {
			c.review(w, r)
			return
		}
		c.create(w, r, gvr, ns)
	case http.MethodGet:
		if name == "" {
			c.list(w, r, gvr, ns)
			return
		}
		c.get(w, r, gvr, ns, name)
	case http.MethodPut:
		c.replace(w, r, gvr, ns, name)
	case http.MethodPatch:
		c.patch(w, r, gvr, ns, name)
	case http.MethodDelete:
		c.remove(w, r, gvr, ns, name)
	default:
		status(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, r.Method+" is not supported")
	}
}

func (c *Cluster) lookupLocked(gv schema.GroupVersion, name string) (metav1.APIResource, bool) {
	for i := range c.resources[gv] {
		if r := c.resources[gv][i]; r.Name == name {
			return r, true
		}
	}

	return metav1.APIResource{}, false
}

func (c *Cluster) serveResourceList(w http.ResponseWriter, gv schema.GroupVersion) {
	c.mx.Lock()
	defer c.mx.Unlock()

	rr, ok := c.resources[gv]
	if !ok {
		status(w, http.StatusNotFound, metav1.StatusReasonNotFound, "group version "+gv.String()+" not found")
		return
	}
	reply(w, http.StatusOK, metav1.APIResourceList{
		TypeMeta:     metav1.TypeMeta{Kind: "APIResourceList", APIVersion: verV1},
		GroupVersion: gv.String(),
		APIResources: rr,
	})
}

func (c *Cluster) review(w http.ResponseWriter, r *http.Request) {
	// Typed clients may send protobuf, so don't assume json here.
	body, err := io.ReadAll(r.Body)
	if err != nil {
		status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
		return
	}
	obj, _, err := scheme.Codecs.UniversalDeserializer().Decode(body, nil, nil)
	sar, ok := obj.(*authorizationv1.SelfSubjectAccessReview)
	if err != nil || !ok || sar.Spec.ResourceAttributes == nil {
		status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, "not a valid SelfSubjectAccessReview")
		return
	}
	verb, res := sar.Spec.ResourceAttributes.Verb, sar.Spec.ResourceAttributes.Resource

	c.mx.Lock()
	allowed := true
	for _, k := range []string{verb + "/" + res, "*/" + res, verb + "/*", "*/*"} {
		if _, ok := c.denied[k]; ok {
			allowed = false
		}
	}
	c.mx.Unlock()

	reply(w, http.StatusCreated, map[string]any{
		keyKind:       "SelfSubjectAccessReview",
		keyAPIVersion: "authorization.k8s.io/v1",
		"spec":        map[string]any{"resourceAttributes": map[string]any{"verb": verb, "resource": res}},
		keyStatus:     map[string]any{"allowed": allowed},
	})
}

func selectors(r *http.Request) (lbl labels.Selector, fld fields.Selector, err error) {
	lbl, err = labels.Parse(r.URL.Query().Get("labelSelector"))
	if err != nil {
		return nil, nil, err
	}
	fld, err = fields.ParseSelector(r.URL.Query().Get("fieldSelector"))
	if err != nil {
		return nil, nil, err
	}

	return lbl, fld, nil
}

func wantsTable(r *http.Request) bool {
	return strings.Contains(r.Header.Get("Accept"), "as=Table")
}

// wantsMetadata tells if the client asked for the metadata of objects only.
func wantsMetadata(r *http.Request) bool {
	return strings.Contains(r.Header.Get("Accept"), "as=PartialObjectMetadata")
}

// partialMetadata returns what a server answers with to a request for the
// metadata of an object.
func partialMetadata(o map[string]any) map[string]any {
	return map[string]any{
		keyAPIVersion: metaV1,
		keyKind:       "PartialObjectMetadata",
		keyMetadata:   o[keyMetadata],
	}
}

func (c *Cluster) list(w http.ResponseWriter, r *http.Request, gvr schema.GroupVersionResource, ns string) {
	lbl, fld, err := selectors(r)
	if err != nil {
		status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
		return
	}
	if q := r.URL.Query().Get("watch"); q == strTrue || q == "1" {
		c.serveWatch(w, r, gvr, ns, lbl, fld)
		return
	}

	c.mx.Lock()
	all := c.listLocked(gvr, ns)
	rv := strconv.FormatInt(c.rv, 10)
	cols := c.columnsLocked(gvr)
	kind := c.kindLocked(gvr)
	c.mx.Unlock()

	items := all[:0]
	for _, o := range all {
		if matchSelectors(o, lbl, fld) {
			items = append(items, o)
		}
	}
	if wantsTable(r) {
		reply(w, http.StatusOK, buildTable(cols, items, rv, r.URL.Query().Get("includeObject")))
		return
	}
	raw := make([]any, len(items))
	for i, o := range items {
		raw[i] = o.Object
		if wantsMetadata(r) {
			raw[i] = partialMetadata(o.Object)
		}
	}
	if wantsMetadata(r) {
		reply(w, http.StatusOK, map[string]any{
			keyAPIVersion: metaV1,
			keyKind:       "PartialObjectMetadataList",
			keyMetadata:   map[string]any{keyRV: rv},
			"items":       raw,
		})
		return
	}
	reply(w, http.StatusOK, map[string]any{
		keyAPIVersion: gvr.GroupVersion().String(),
		keyKind:       kind + "List",
		keyMetadata:   map[string]any{keyRV: rv},
		"items":       raw,
	})
}

func (c *Cluster) columnsLocked(gvr schema.GroupVersionResource) []string {
	if cc, ok := c.columns[gvr]; ok {
		return cc
	}

	return []string{"Name", "Age"}
}

func (c *Cluster) kindLocked(gvr schema.GroupVersionResource) string {
	if r, ok := c.lookupLocked(gvr.GroupVersion(), gvr.Resource); ok {
		return r.Kind
	}

	return ""
}

func buildTable(cols []string, items []*unstructured.Unstructured, rv, include string) *metav1.Table {
	t := &metav1.Table{
		TypeMeta:          metav1.TypeMeta{Kind: "Table", APIVersion: metaV1},
		ListMeta:          metav1.ListMeta{ResourceVersion: rv},
		ColumnDefinitions: make([]metav1.TableColumnDefinition, len(cols)),
	}
	for i, n := range cols {
		t.ColumnDefinitions[i] = metav1.TableColumnDefinition{Name: n, Type: "string"}
	}
	for _, o := range items {
		row := metav1.TableRow{Cells: make([]any, len(cols))}
		for i, n := range cols {
			switch n {
			case "Name":
				row.Cells[i] = o.GetName()
			case "Age":
				row.Cells[i] = duration.HumanDuration(time.Since(o.GetCreationTimestamp().Time))
			default:
				row.Cells[i] = ""
			}
		}
		var obj any
		switch include {
		case "None":
		case "Object":
			obj = o.Object
		default:
			obj = map[string]any{
				keyAPIVersion: metaV1,
				keyKind:       "PartialObjectMetadata",
				keyMetadata:   o.Object["metadata"],
			}
		}
		if obj != nil {
			raw, _ := json.Marshal(obj)
			row.Object = runtime.RawExtension{Raw: raw}
		}
		t.Rows = append(t.Rows, row)
	}

	return t
}

func (c *Cluster) get(w http.ResponseWriter, r *http.Request, gvr schema.GroupVersionResource, ns, name string) {
	o, ok := c.Get(gvr, ns, name)
	if !ok {
		notFound(w, gvr, name)
		return
	}
	if wantsTable(r) {
		c.mx.Lock()
		cols, rv := c.columnsLocked(gvr), strconv.FormatInt(c.rv, 10)
		c.mx.Unlock()
		reply(w, http.StatusOK, buildTable(cols, []*unstructured.Unstructured{o}, rv, r.URL.Query().Get("includeObject")))
		return
	}
	reply(w, http.StatusOK, o.Object)
}

func decodeObject(w http.ResponseWriter, r *http.Request) (*unstructured.Unstructured, bool) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
		return nil, false
	}
	o := &unstructured.Unstructured{}
	if bytes.HasPrefix(body, protobufMagic) {
		// Typed clients send protobuf for the built-in types.
		if err := decodeTyped(body, o); err != nil {
			status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
			return nil, false
		}

		return o, true
	}
	if err := o.UnmarshalJSON(body); err != nil {
		status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
		return nil, false
	}

	return o, true
}

func (c *Cluster) create(w http.ResponseWriter, r *http.Request, gvr schema.GroupVersionResource, ns string) {
	o, ok := decodeObject(w, r)
	if !ok {
		return
	}
	if ns != "" {
		o.SetNamespace(ns)
	}

	c.mx.Lock()
	defer c.mx.Unlock()
	if o.GetName() == "" && o.GetGenerateName() != "" {
		o.SetName(o.GetGenerateName() + strconv.FormatInt(c.uid+1, 36))
	}
	if _, exists := c.store[gvr][key(o.GetNamespace(), o.GetName())]; exists {
		status(w, http.StatusConflict, metav1.StatusReasonAlreadyExists, fmt.Sprintf("%s %q already exists", gvr.Resource, o.GetName()))
		return
	}
	if !dryRun(r) {
		c.upsertLocked(gvr, o)
	}
	reply(w, http.StatusCreated, o.Object)
}

func (c *Cluster) replace(w http.ResponseWriter, r *http.Request, gvr schema.GroupVersionResource, ns, name string) {
	o, ok := decodeObject(w, r)
	if !ok {
		return
	}
	o.SetName(name)
	if ns != "" {
		o.SetNamespace(ns)
	}

	c.mx.Lock()
	defer c.mx.Unlock()
	if _, exists := c.store[gvr][key(ns, name)]; !exists {
		notFound(w, gvr, name)
		return
	}
	if !dryRun(r) {
		c.upsertLocked(gvr, o)
	}
	reply(w, http.StatusOK, o.Object)
}

func (c *Cluster) patch(w http.ResponseWriter, r *http.Request, gvr schema.GroupVersionResource, ns, name string) {
	ct := r.Header.Get("Content-Type")
	if ct != patchMerge && ct != patchStrategic && ct != patchApply {
		status(w, http.StatusUnsupportedMediaType, metav1.StatusReasonUnsupportedMediaType, "only merge patches are supported, got "+ct)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
		return
	}
	patch := map[string]any{}
	if err := utiljson.Unmarshal(body, &patch); err != nil {
		status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
		return
	}

	c.mx.Lock()
	defer c.mx.Unlock()
	cur, exists := c.store[gvr][key(ns, name)]
	if !exists && ct == patchApply {
		// Server side apply creates what is missing.
		o := &unstructured.Unstructured{Object: patch}
		o.SetName(name)
		if ns != "" {
			o.SetNamespace(ns)
		}
		if !dryRun(r) {
			c.upsertLocked(gvr, o)
		}
		reply(w, http.StatusCreated, o.Object)
		return
	}
	if !exists {
		notFound(w, gvr, name)
		return
	}
	o := cur.DeepCopy()
	mergePatch(o.Object, patch)
	if !dryRun(r) {
		c.upsertLocked(gvr, o)
	}
	reply(w, http.StatusOK, o.Object)
}

// mergePatch applies an RFC 7386 JSON merge patch.
func mergePatch(dst, patch map[string]any) {
	for k, v := range patch {
		switch pv := v.(type) {
		case nil:
			delete(dst, k)
		case map[string]any:
			if dm, ok := dst[k].(map[string]any); ok {
				mergePatch(dm, pv)
				continue
			}
			dst[k] = pv
		default:
			dst[k] = v
		}
	}
}

func (c *Cluster) remove(w http.ResponseWriter, r *http.Request, gvr schema.GroupVersionResource, ns, name string) {
	if name == "" {
		status(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed, "collection delete is not supported")
		return
	}

	c.mx.Lock()
	defer c.mx.Unlock()
	if _, ok := c.store[gvr][key(ns, name)]; !ok {
		notFound(w, gvr, name)
		return
	}
	if !dryRun(r) && !dryRunBody(r) {
		c.deleteLocked(gvr, ns, name)
	}
	reply(w, http.StatusOK, metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: verV1}, Status: metav1.StatusSuccess})
}

func notFound(w http.ResponseWriter, gvr schema.GroupVersionResource, name string) {
	status(w, http.StatusNotFound, metav1.StatusReasonNotFound, fmt.Sprintf("%s %q not found", gvr.Resource, name))
}

func status(w http.ResponseWriter, code int, reason metav1.StatusReason, msg string) {
	reply(w, code, metav1.Status{
		TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: verV1},
		Status:   metav1.StatusFailure,
		Message:  msg,
		Reason:   reason,
		Code:     int32(code),
	})
}

func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

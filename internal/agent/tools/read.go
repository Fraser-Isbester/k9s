// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/drift"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/istio"
	"github.com/derailed/k9s/internal/render"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
)

const (
	versionTTL     = time.Minute
	versionTimeout = 3 * time.Second
	viewTimeout    = 2 * time.Second
	driftTimeout   = 10 * time.Second
	maxLogBytes    = 1 << 20
	tableAccept    = "application/json;as=Table;v=v1;g=meta.k8s.io,application/json"
)

// coreEvents is the core events API, whose objects carry the fields the tools read.
var coreEvents = client.NewGVR("v1/events").GVR()

// versionEntry is a server version remembered for a while.
type versionEntry struct {
	version string
	at      time.Time
}

type clusterInfo struct {
	Cluster      string `json:"cluster"`
	Alias        string `json:"alias,omitempty"`
	Primary      bool   `json:"primary,omitempty"`
	Health       string `json:"health"`
	Error        string `json:"error,omitempty"`
	ReadOnly     bool   `json:"readOnly"`
	Writable     bool   `json:"writable"`
	AutoApproved bool   `json:"autoApproved,omitempty"`
	Version      string `json:"serverVersion,omitempty"`
}

func readClusters(cc *callCtx) (*output, error) {
	r := cc.r
	if r.o.Fleet == nil {
		return &output{text: "[]"}, nil
	}
	aliases := r.o.Aliases()
	sessions := r.o.Fleet.Sessions()
	primary := r.o.Fleet.Primary()

	infos := make([]clusterInfo, len(sessions))
	var wg sync.WaitGroup
	for i, s := range sessions {
		ro := r.o.ReadOnly(s.Context())
		info := clusterInfo{
			Cluster:  s.Context(),
			Alias:    aliases[s.Context()],
			Primary:  primary != nil && primary.Name() == s.Name(),
			Health:   s.Health().String(),
			ReadOnly: ro,
			Writable: r.o.Writes && !ro && r.writable(s.Context()) == nil && s.Health() == fleet.Ready,
		}
		if err := s.Err(); err != nil && s.Health() != fleet.Ready {
			info.Error = limit(scrubText(err.Error()), maxAuditError)
		}
		info.AutoApproved = r.isAuto(s.Context())
		infos[i] = info
		if s.Health() == fleet.Ready || s.Health() == fleet.Degraded {
			wg.Add(1)
			go func() {
				defer wg.Done()
				infos[i].Version = r.serverVersion(cc, s)
			}()
		}
	}
	wg.Wait()
	slices.SortFunc(infos, func(a, b clusterInfo) int { return strings.Compare(a.Cluster, b.Cluster) })

	raw, err := json.MarshalIndent(infos, "", "  ")
	if err != nil {
		return nil, err
	}

	return &output{text: string(raw), note: plural(len(infos), "cluster")}, nil
}

// serverVersion returns the version of a cluster's API server, from a cache.
func (r *Registry) serverVersion(cc *callCtx, s *fleet.Session) string {
	name := s.Context()
	r.mx.Lock()
	v, ok := r.vers[name]
	r.mx.Unlock()
	if ok && r.o.Now().Sub(v.at) < versionTTL {
		return v.version
	}
	conn := s.Conn()
	if conn == nil {
		return ""
	}
	done := make(chan string, 1)
	go func() {
		info, err := conn.ServerVersion()
		if err != nil || info == nil {
			done <- ""
			return
		}
		done <- info.GitVersion
	}()
	select {
	case ver := <-done:
		r.mx.Lock()
		r.vers[name] = versionEntry{version: ver, at: r.o.Now()}
		r.mx.Unlock()

		return ver
	case <-time.After(versionTimeout):
		return ""
	case <-cc.ctx.Done():
		return ""
	}
}

func readAPIResources(cc *callCtx) (*output, error) {
	rr, err := resources(cc.sess)
	if err != nil {
		return nil, err
	}
	filter := strings.ToLower(strings.TrimSpace(cc.a.Filter))
	rows := make([][]string, 0, len(rr))
	for _, k := range rr {
		m := k.meta
		hay := strings.ToLower(strings.Join(append([]string{m.Name, m.Kind, m.Group}, m.ShortNames...), " "))
		if filter != "" && !strings.Contains(hay, filter) {
			continue
		}
		rows = append(rows, []string{m.Name, strings.Join(m.ShortNames, ","), k.gvr.GV().String(), fmt.Sprint(m.Namespaced), m.Kind})
	}
	if len(rows) == 0 {
		return &output{text: "no resource matches", note: "0 resources"}, nil
	}

	return &output{text: grid([]string{colName, "SHORTNAMES", "APIVERSION", "NAMESPACED", "KIND"}, rows), note: plural(len(rows), "resource")}, nil
}

// resourceClient returns the dynamic client of a resource in a namespace.
func (cc *callCtx) resourceClient(k kubeResource, ns string) (dynamic.ResourceInterface, error) {
	dial, err := cc.sess.Conn().DynDial()
	if err != nil {
		return nil, err
	}
	ri := dial.Resource(k.gvr.GVR())
	if k.meta.Namespaced {
		return ri.Namespace(ns), nil
	}

	return ri, nil
}

// needNamespace checks a namespaced resource comes with a namespace.
func needNamespace(k kubeResource, ns string) error {
	if k.meta.Namespaced && ns == "" {
		return fmt.Errorf("namespace is required for %s", k.meta.Name)
	}

	return nil
}

type tableDoc struct {
	Kind              string `json:"kind"`
	ColumnDefinitions []struct {
		Name     string `json:"name"`
		Priority int32  `json:"priority"`
	} `json:"columnDefinitions"`
	Rows []struct {
		Cells  []any           `json:"cells"`
		Object json.RawMessage `json:"object"`
	} `json:"rows"`
	Items    []unstructured.Unstructured `json:"items"`
	Metadata struct {
		Continue  string `json:"continue"`
		Remaining *int64 `json:"remainingItemCount"`
	} `json:"metadata"`
}

func readList(cc *callCtx) (*output, error) {
	k, err := findResource(cc.sess, cc.a.Resource, "list")
	if err != nil {
		return nil, err
	}
	ns := cc.a.Namespace
	if !k.meta.Namespaced {
		ns = ""
	}
	n := cc.a.Limit
	if n < 1 {
		n = defaultListLimit
	}

	raw, err := cc.table(k, ns, n)
	if err != nil {
		return nil, err
	}
	var doc tableDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("reading the answer of the cluster: %w", err)
	}
	header, rows := doc.grid(k.meta.Namespaced && ns == "")
	total := len(rows)
	if total > n {
		rows = rows[:n]
	}
	if total == 0 {
		return &output{text: "no resources found", note: "0 rows"}, nil
	}

	text := grid(header, rows)
	switch {
	case doc.Metadata.Continue != "":
		text += fmt.Sprintf("\n[more rows: pass continue=%q for the next page]", doc.Metadata.Continue)
	case total > n:
		text += fmt.Sprintf("\n[showing %d of %d rows: narrow with namespace, labelSelector or fieldSelector]", n, total)
	}

	return &output{text: text, note: plural(len(rows), "row")}, nil
}

// table asks the cluster for a Table of a resource.
func (cc *callCtx) table(k kubeResource, ns string, n int) ([]byte, error) {
	cfg, err := cc.sess.Conn().RestConfig()
	if err != nil {
		return nil, err
	}
	cfg = rest.CopyConfig(cfg)
	gv := k.gvr.GV()
	cfg.GroupVersion = &gv
	cfg.APIPath = "/apis"
	if gv.Group == "" {
		cfg.APIPath = "/api"
	}
	cfg.ContentType = "application/json"
	cfg.AcceptContentTypes = "application/json"
	cfg.NegotiatedSerializer = scheme.Codecs.WithoutConversion()
	rc, err := rest.RESTClientFor(cfg)
	if err != nil {
		return nil, err
	}
	req := rc.Get().Resource(k.gvr.R()).SetHeader("Accept", tableAccept).Param("limit", fmt.Sprint(n))
	if ns != "" {
		req = req.Namespace(ns)
	}
	for param, v := range map[string]string{"labelSelector": cc.a.LabelSelector, "fieldSelector": cc.a.FieldSelector, "continue": cc.a.Continue} {
		if v != "" {
			req = req.Param(param, v)
		}
	}

	return req.Do(cc.ctx).Raw()
}

// grid shapes a Table, or a plain list from a server that has no tables, as
// columns. Wide columns (priority above zero) are left out.
func (d *tableDoc) grid(withNS bool) (header []string, rows [][]string) {
	if d.Kind != "Table" {
		header = []string{colName, "AGE"}
		if withNS {
			header = []string{"NAMESPACE", colName, "AGE"}
		}
		for i := range d.Items {
			o := &d.Items[i]
			row := []string{o.GetName(), age(o.GetCreationTimestamp().Time)}
			if withNS {
				row = append([]string{o.GetNamespace()}, row...)
			}
			rows = append(rows, row)
		}

		return header, rows
	}
	var keep []int
	if withNS {
		header = append(header, "NAMESPACE")
	}
	for i, c := range d.ColumnDefinitions {
		if c.Priority == 0 {
			keep = append(keep, i)
			header = append(header, strings.ToUpper(c.Name))
		}
	}
	for _, r := range d.Rows {
		var row []string
		if withNS {
			var meta struct {
				Metadata struct {
					Namespace string `json:"namespace"`
				} `json:"metadata"`
			}
			_ = json.Unmarshal(r.Object, &meta)
			row = append(row, meta.Metadata.Namespace)
		}
		for _, i := range keep {
			if i < len(r.Cells) {
				row = append(row, cell(r.Cells[i]))
			} else {
				row = append(row, "")
			}
		}
		rows = append(rows, row)
	}

	return header, rows
}

func age(t time.Time) string {
	if t.IsZero() {
		return ""
	}

	return time.Since(t).Round(time.Second).String()
}

func readGet(cc *callCtx) (*output, error) {
	k, err := findResource(cc.sess, cc.a.Resource, "get")
	if err != nil {
		return nil, err
	}
	if nerr := needNamespace(k, cc.a.Namespace); nerr != nil {
		return nil, nerr
	}
	ri, err := cc.resourceClient(k, cc.a.Namespace)
	if err != nil {
		return nil, err
	}
	o, err := ri.Get(cc.ctx, cc.a.Name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	cc.r.redactObject(o, cc.a.ShowManaged)
	text, err := encode(o, cc.a.Format)
	if err != nil {
		return nil, err
	}

	return &output{text: text, note: objectOf(&cc.a)}, nil
}

func readDescribe(cc *callCtx) (*output, error) {
	k, err := findResource(cc.sess, cc.a.Resource, "get")
	if err != nil {
		return nil, err
	}
	if nerr := needNamespace(k, cc.a.Namespace); nerr != nil {
		return nil, nerr
	}
	path := cc.a.Name
	if k.meta.Namespaced {
		path = cc.a.Namespace + "/" + cc.a.Name
	}
	text, err := dao.Describe(cc.sess.Conn(), k.gvr, path)
	if err != nil {
		return nil, err
	}

	return &output{text: text, note: objectOf(&cc.a)}, nil
}

func readLogs(cc *callCtx) (*output, error) {
	a := &cc.a
	dial, err := cc.sess.Conn().DialLogs()
	if err != nil {
		return nil, err
	}
	n := int64(a.TailLines)
	if n < 1 {
		n = defaultTailLines
	}
	opts := &corev1.PodLogOptions{Container: a.Container, TailLines: &n, Previous: a.Previous}
	if a.SinceSeconds > 0 {
		since := int64(a.SinceSeconds)
		opts.SinceSeconds = &since
	}
	capBytes := int64(maxLogBytes)
	opts.LimitBytes = &capBytes
	stream, err := dial.CoreV1().Pods(a.Namespace).GetLogs(a.Pod, opts).Stream(cc.ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = stream.Close() }()
	body, err := io.ReadAll(io.LimitReader(stream, maxLogBytes))
	if err != nil {
		return nil, err
	}

	lines := strings.Split(strings.TrimRight(string(body), "\n"), "\n")
	if len(body) == 0 {
		lines = nil
	}
	if g := strings.ToLower(a.Grep); g != "" {
		lines = slices.DeleteFunc(lines, func(l string) bool { return !strings.Contains(strings.ToLower(l), g) })
	}
	if len(lines) == 0 {
		return &output{text: "no log lines", note: "0 lines"}, nil
	}

	return &output{text: cc.r.tailText(lines), note: plural(len(lines), "line")}, nil
}

// tailText joins lines keeping the last ones that fit the result cap, since
// the end of a log is what matters.
func (r *Registry) tailText(lines []string) string {
	budget := r.o.MaxResultBytes - 128
	size, from := 0, len(lines)
	for from > 0 && size+len(lines[from-1])+1 <= budget {
		from--
		size += len(lines[from]) + 1
	}
	if from == len(lines) {
		from = len(lines) - 1
	}
	text := strings.Join(lines[from:], "\n")
	if from > 0 {
		text = fmt.Sprintf("[%d earlier lines omitted: narrow with tailLines, sinceSeconds or grep]\n%s", from, text)
	}

	return text
}

func readEvents(cc *callCtx) (*output, error) {
	a := &cc.a
	dial, err := cc.sess.Conn().DynDial()
	if err != nil {
		return nil, err
	}
	var sel []string
	if a.Kind != "" {
		sel = append(sel, "involvedObject.kind="+a.Kind)
	}
	if a.Name != "" {
		sel = append(sel, "involvedObject.name="+a.Name)
	}
	if len(a.Types) == 1 {
		sel = append(sel, "type="+a.Types[0])
	}
	ri := dial.Resource(coreEvents)
	var ei dynamic.ResourceInterface = ri
	if a.Namespace != "" {
		ei = ri.Namespace(a.Namespace)
	}
	list, err := ei.List(cc.ctx, metav1.ListOptions{FieldSelector: strings.Join(sel, ",")})
	if err != nil {
		return nil, err
	}

	type event struct {
		at                               time.Time
		ns, typ, reason, object, message string
		count                            int64
	}
	var evs []event
	now := cc.r.o.Now()
	for i := range list.Items {
		o := &list.Items[i]
		at := eventTime(o)
		if a.SinceSeconds > 0 && now.Sub(at) > time.Duration(a.SinceSeconds)*time.Second {
			continue
		}
		typ, _, _ := unstructured.NestedString(o.Object, "type")
		if len(a.Types) > 0 && !slices.Contains(a.Types, typ) {
			continue
		}
		kind, _, _ := unstructured.NestedString(o.Object, "involvedObject", "kind")
		name, _, _ := unstructured.NestedString(o.Object, "involvedObject", "name")
		reason, _, _ := unstructured.NestedString(o.Object, "reason")
		msg, _, _ := unstructured.NestedString(o.Object, "message")
		count, _, _ := unstructured.NestedInt64(o.Object, "count")
		evs = append(evs, event{at: at, ns: o.GetNamespace(), typ: typ, reason: reason, object: strings.ToLower(kind) + "/" + name, message: cell(msg), count: count})
	}
	slices.SortStableFunc(evs, func(x, y event) int { return x.at.Compare(y.at) })
	n := a.Limit
	if n < 1 {
		n = defaultListLimit
	}
	skipped := 0
	if len(evs) > n {
		skipped = len(evs) - n
		evs = evs[skipped:]
	}
	if len(evs) == 0 {
		return &output{text: "no events found", note: "0 events"}, nil
	}

	header := []string{"LAST SEEN", "TYPE", "REASON", "OBJECT", "COUNT", "MESSAGE"}
	if a.Namespace == "" {
		header = append([]string{"NAMESPACE"}, header...)
	}
	rows := make([][]string, 0, len(evs))
	for i := range evs {
		e := &evs[i]
		row := []string{age(e.at), e.typ, e.reason, e.object, fmt.Sprint(max(e.count, 1)), e.message}
		if a.Namespace == "" {
			row = append([]string{e.ns}, row...)
		}
		rows = append(rows, row)
	}
	text := grid(header, rows)
	if skipped > 0 {
		text += fmt.Sprintf("\n[%d older events left out: narrow with namespace, kind, name or sinceSeconds]", skipped)
	}

	return &output{text: text, note: plural(len(evs), "event")}, nil
}

// eventTime is when an event last happened, whichever field the cluster fills.
func eventTime(o *unstructured.Unstructured) time.Time {
	for _, path := range [][]string{{"lastTimestamp"}, {"eventTime"}, {"series", "lastObservedTime"}, {"firstTimestamp"}, {keyMetadata, "creationTimestamp"}} {
		s, _, _ := unstructured.NestedString(o.Object, path...)
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil && !t.IsZero() {
			return t
		}
	}

	return time.Time{}
}

// members returns the named clusters as the Istio models see them.
func (cc *callCtx) members() ([]istio.Member, error) {
	seen := make(map[string]bool)
	var (
		out      []istio.Member
		readable int
		down     []string
	)
	primary := cc.r.o.Fleet.Primary()
	for _, name := range cc.a.Clusters {
		sess, err := cc.r.sessionOf(name)
		if err != nil {
			return nil, err
		}
		if seen[sess.Context()] {
			return nil, fmt.Errorf("cluster %q is named twice", sess.Context())
		}
		seen[sess.Context()] = true
		if sess.Readable() {
			readable++
		} else {
			down = append(down, fmt.Sprintf("%s is %s", sess.Context(), sess.Health()))
		}
		out = append(out, istio.Member{
			Name:    string(sess.Name()),
			Context: sess.Context(),
			Display: sess.Context(),
			Health:  sess.Health().String(),
			Ready:   sess.Readable(),
			Primary: primary != nil && primary.Name() == sess.Name(),
			Factory: sess.Factory(),
		})
	}
	if len(out) < 2 {
		return nil, errors.New("name at least two different clusters")
	}
	// A cluster that cannot be read is left out by the models and named in the
	// answer. With fewer than two left there is nothing to compare, and why.
	if readable < 2 {
		return nil, fmt.Errorf("fewer than two of the clusters can be read: %s", strings.Join(down, ", "))
	}

	return out, nil
}

func (cc *callCtx) istioEnv() (*istio.Env, error) {
	mm, err := cc.members()
	if err != nil {
		return nil, err
	}

	return &istio.Env{Members: func() []istio.Member { return mm }, RootNS: cc.r.o.RootNS, Timeout: driftTimeout}, nil
}

func readDrift(cc *callCtx) (*output, error) {
	env, err := cc.istioEnv()
	if err != nil {
		return nil, err
	}
	only := true
	if cc.a.OnlyDrifted != nil {
		only = *cc.a.OnlyDrifted
	}
	var stats istio.DriftStats
	ctx := istio.WithEnv(cc.ctx, env)
	ctx = istio.WithDrift(ctx, &istio.DriftOpts{Kinds: cc.a.Kinds, OnlyDrifted: only, Stats: &stats})
	oo, err := (&istio.Drift{}).List(ctx, cc.a.Namespace)
	if err != nil {
		return nil, err
	}
	drifted, total, failed := stats.Snapshot()

	n := cc.a.Limit
	if n < 1 {
		n = defaultListLimit
	}
	rows := make([][]string, 0, len(oo))
	for _, o := range oo {
		if e, ok := o.(*render.DriftEntry); ok {
			rows = append(rows, []string{e.Kind, e.Namespace + "/" + e.Name, e.Clusters, e.Images, e.Replicas, e.Ready, e.Rev, e.Drift})
		}
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%d of %d workloads differ between %s.", drifted, total, strings.Join(cc.a.Clusters, ", "))
	if len(failed) > 0 {
		fmt.Fprintf(&b, " Not read: %s.", strings.Join(failed, ", "))
	}
	if len(rows) == 0 {
		b.WriteString("\nNothing to list.")

		return &output{text: b.String(), note: fmt.Sprintf("%d of %d differ", drifted, total)}, nil
	}
	shown := rows
	if len(shown) > n {
		shown = shown[:n]
	}
	b.WriteString("\n" + grid([]string{"KIND", "WORKLOAD", "CLUSTERS", "IMAGES", "REPLICAS", "READY", "REVISION", "DRIFT"}, shown))
	if len(rows) > n {
		fmt.Fprintf(&b, "\n[showing %d of %d rows: narrow with namespace or kinds]", n, len(rows))
	}

	return &output{text: b.String(), note: fmt.Sprintf("%d of %d differ", drifted, total)}, nil
}

func readDriftDiff(cc *callCtx) (*output, error) {
	env, err := cc.istioEnv()
	if err != nil {
		return nil, err
	}
	gvr, ok := istio.GVROf(cc.a.Kind)
	if !ok || !slices.Contains(drift.Kinds, cc.a.Kind) {
		return nil, fmt.Errorf("kind %q cannot be compared", cc.a.Kind)
	}
	text, err := istio.DiffOf(cc.ctx, env, gvr, cc.a.Namespace+"/"+cc.a.Name)
	if err != nil {
		return nil, err
	}

	return &output{text: strings.TrimRight(text, "\n"), note: objectOf(&args{Resource: cc.a.Kind, Namespace: cc.a.Namespace, Name: cc.a.Name})}, nil
}

func readMesh(cc *callCtx) (*output, error) {
	id, idErr := istio.Identify(cc.ctx, cc.sess.Factory(), cc.r.o.RootNS)
	var b strings.Builder
	line := func(k, v string) {
		if v == "" {
			v = "unknown"
		}
		fmt.Fprintf(&b, "%-10s %s\n", k+":", v)
	}
	line("clusterID", id.ClusterID)
	line("network", id.Network)
	line("regions", id.Regions)
	line("revisions", id.Revisions)
	line("version", id.Version)
	if idErr != nil {
		fmt.Fprintf(&b, "note: the identity may be incomplete: %v\n", idErr)
	}

	ps, err := istio.ListPeers(cc.ctx, cc.sess.Factory(), cc.r.o.RootNS)
	switch {
	case err != nil:
		fmt.Fprintf(&b, "peers: %v\n", err)
	default:
		rows := make([][]string, 0, len(ps.Peers))
		for _, p := range ps.Peers {
			rows = append(rows, []string{p.ClusterID, p.Server, p.SecretName})
		}
		b.WriteString("peers:\n" + grid([]string{"CLUSTERID", "SERVER", "SECRET"}, rows) + "\n")
	}
	for _, s := range ps.Skipped {
		fmt.Fprintf(&b, "skipped: %s\n", s)
	}

	return &output{text: strings.TrimRight(b.String(), "\n"), note: "mesh identity"}, nil
}

func readView(cc *callCtx) (*output, error) {
	ctx, cancel := context.WithTimeout(cc.ctx, viewTimeout)
	defer cancel()
	snap, err := cc.r.o.View.Snapshot(ctx)
	if err != nil {
		return nil, fmt.Errorf("reading the view: %w", err)
	}
	ref := func(r *struct{ Cluster, Namespace, Name string }) string {
		return strings.TrimPrefix(r.Cluster+" "+r.Namespace+"/"+r.Name, " ")
	}
	m := map[string]any{
		argCommand: snap.Command, "resource": snap.GVR, "namespace": snap.Namespace,
		argCluster: snap.Cluster, "filter": snap.Filter, "labels": snap.Labels,
	}
	if snap.Selected != nil {
		m["selected"] = ref((*struct{ Cluster, Namespace, Name string })(snap.Selected))
	}
	if len(snap.Marked) > 0 {
		marked := make([]string, 0, len(snap.Marked))
		for i := range snap.Marked {
			marked = append(marked, ref((*struct{ Cluster, Namespace, Name string })(&snap.Marked[i])))
		}
		m["marked"] = marked
	}
	for k, v := range m {
		if s, ok := v.(string); ok && s == "" {
			delete(m, k)
		}
	}
	raw, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}

	return &output{text: string(raw), note: "current view"}, nil
}

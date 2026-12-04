// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package istio

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// What a traffic row can be flagged with.
const (
	FlagNoEndpoints   = "no-endpoints"
	FlagSingleCluster = "single-cluster"
	FlagNoOutlier     = "no-outlier"
	FlagDRDrift       = "dr-drift"
	FlagVSDrift       = "vs-drift"
	FlagGlobalOff     = "global-off"
	FlagEWDown        = "ew-down"
)

// flagOrder is the order flags are listed in.
var flagOrder = []string{FlagNoEndpoints, FlagSingleCluster, FlagNoOutlier, FlagDRDrift, FlagVSDrift, FlagGlobalOff, FlagEWDown}

// What a cluster does about failover for a service.
const (
	failNone     = "none"
	failOutlier  = "outlier"
	failLocality = "locality"
)

const (
	// maxSlots is how many clusters are told apart in a cell. Beyond it, cells
	// summarize: a row must not outgrow the screen.
	maxSlots = 4
	// maxAlias bounds the alias of a cluster in a cell.
	maxAlias = 12

	absentSlot  = "-"
	unknownSlot = "?"

	regionKey      = "topology.kubernetes.io/region"
	zoneKey        = "topology.kubernetes.io/zone"
	serviceNameKey = "kubernetes.io/service-name"
	clusterDomain  = "svc.cluster.local"
)

// exportKeys are the label and annotation keys that restrict where a Service
// is exported to; "." keeps it in its own namespace, and so in its cluster.
var exportKeys = []string{"networking.istio.io/exportTo", "topology.istio.io/exportTo"}

type ewState int

const (
	ewUnknown ewState = iota
	ewUp
	ewDown
)

// serviceView is what a cluster tells of a Service.
type serviceView struct {
	Namespace, Name string
	// External is true for an ExternalName service: it has no endpoints.
	External bool
	// Ready and Total count the endpoints.
	Ready, Total int
	// Localities lists the region/zone of the ready endpoints, distinct.
	Localities []string
	// Local is true if the service is restricted to its namespace.
	Local bool
}

// clusterView is what a cluster tells of the mesh.
type clusterView struct {
	// Name is the cluster, Display what to call it.
	Name, Display string
	// Err is set if the cluster could not be read.
	Err error
	// NoIstio is true if the cluster serves no Istio networking resources.
	NoIstio bool
	EW      ewState
	// RootNS is the Istio root namespace, blank for the default one.
	RootNS string
	// Network is the Istio network of the cluster, blank if it tells none.
	Network  string
	Services map[string]*serviceView
	DRs, VSs []*unstructured.Unstructured
}

func (c *clusterView) alias() string {
	a := c.Display
	if a == "" {
		a = c.Name
	}
	if r := []rune(a); len(r) > maxAlias {
		a = string(r[:maxAlias-1]) + "…"
	}

	return a
}

// TrafficRow is a service across the clusters of the fleet.
type TrafficRow struct {
	Namespace, Name string
	Clusters        string
	Endpoints       string
	Localities      string
	Failover        string
	VS              string
	Flags           []string

	cells cells
}

// cells holds what a row says per cluster, in the order of the clusters.
type cells struct {
	clusters, endpoints, localities, failover, vs []string
	// held tells which clusters hold the service.
	held []bool
	// rawLocs are the localities of each cluster, for summaries.
	rawLocs [][]string
	ready   []int
	total   []int
}

// Flagged returns true if something is off.
func (r *TrafficRow) Flagged() bool { return len(r.Flags) > 0 }

// FlagsText lists the flags.
func (r *TrafficRow) FlagsText() string { return strings.Join(r.Flags, ",") }

// TrafficResult is the outcome of a computation.
type TrafficResult struct {
	Rows    []TrafficRow
	Flagged int
	Total   int
}

// hostMatches tells if a host designates a service. owner is the namespace
// of the resource that holds the host: a short host is a service of that
// namespace. Hosts are matched whole; wildcards are not expanded.
func hostMatches(host, owner, ns, name string) bool {
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	switch host {
	case "":
		return false
	case name:
		return owner == ns
	case name + "." + ns, name + "." + ns + ".svc", name + "." + ns + "." + clusterDomain:
		return true
	}

	return false
}

// exactHost ranks a host that names the service above any wildcard.
const exactHost = 1 << 30

// hostRank tells how closely the host of a DestinationRule designates a
// service: exactHost if it names it, the length of what a wildcard host pins
// down if it covers it, and -1 if it does not apply.
func hostRank(host, owner, ns, name string) int {
	if hostMatches(host, owner, ns, name) {
		return exactHost
	}
	host = strings.ToLower(strings.TrimSuffix(host, "."))
	suffix, ok := strings.CutPrefix(host, "*")
	if !ok || !strings.HasSuffix(name+"."+ns+"."+clusterDomain, suffix) {
		return -1
	}

	return len(suffix)
}

// policyScope is what a traffic policy does where it applies: a rule, one of
// its subsets, or a port of either.
type policyScope struct {
	// locality is true if locality failover or distribution is set up.
	locality bool
	// needsOutlier is true if what is set up only takes effect once outliers
	// are detected: failover does, distribution does not.
	needsOutlier bool
	// outlier is true if outliers are detected. A detection with no setting
	// counts: it runs with the defaults.
	outlier bool
}

func scopeOf(tp map[string]any) policyScope {
	var sc policyScope
	_, sc.outlier = tp["outlierDetection"].(map[string]any)
	set, ok, _ := unstructured.NestedMap(tp, "loadBalancer", "localityLbSetting")
	if !ok {
		return sc
	}
	if on, ok := set["enabled"].(bool); ok && !on {
		return sc
	}
	if !isEmpty(set["failover"]) || !isEmpty(set["failoverPriority"]) {
		sc.locality, sc.needsOutlier = true, true
	}
	if !isEmpty(set["distribute"]) {
		sc.locality = true
	}

	return sc
}

// portScopes are the scopes of the ports a policy sets apart. A port takes
// nothing from the policy it is in: what it does not state is the default.
func portScopes(tp map[string]any) []policyScope {
	ports, _ := tp["portLevelSettings"].([]any)
	out := make([]policyScope, 0, len(ports))
	for _, p := range ports {
		if pm, ok := p.(map[string]any); ok {
			out = append(out, scopeOf(pm))
		}
	}

	return out
}

// scopesOf lists the scopes of a DestinationRule. A subset takes from the
// policy of the rule what its own does not state.
func scopesOf(dr *unstructured.Unstructured) []policyScope {
	var out []policyScope
	top, ok, _ := unstructured.NestedMap(dr.Object, "spec", "trafficPolicy")
	if ok {
		out = append(append(out, scopeOf(top)), portScopes(top)...)
	}
	subsets, _, _ := unstructured.NestedSlice(dr.Object, "spec", "subsets")
	for _, s := range subsets {
		sm, _ := s.(map[string]any)
		tp, ok, _ := unstructured.NestedMap(sm, "trafficPolicy")
		if !ok {
			continue
		}
		eff := maps.Clone(tp)
		for _, k := range []string{"loadBalancer", "outlierDetection"} {
			if _, set := eff[k]; !set && top[k] != nil {
				eff[k] = top[k]
			}
		}
		out = append(append(out, scopeOf(eff)), portScopes(tp)...)
	}

	return out
}

// failoverOf tells what a DestinationRule does for failover: locality is true
// if any of its scopes sets up locality failover or distribution, outlier if
// any detects outliers, and noOutlier if one sets up a locality failover that
// can't take effect, as that same scope detects no outliers.
func failoverOf(dr *unstructured.Unstructured) (locality, outlier, noOutlier bool) {
	for _, sc := range scopesOf(dr) {
		locality = locality || sc.locality
		outlier = outlier || sc.outlier
		noOutlier = noOutlier || (sc.needsOutlier && !sc.outlier)
	}

	return locality, outlier, noOutlier
}

func isEmpty(v any) bool {
	switch t := v.(type) {
	case []any:
		return len(t) == 0
	case map[string]any:
		return len(t) == 0
	default:
		return v == nil
	}
}

// drsFor returns the DestinationRules of a cluster that apply to a service.
// Those of the namespace of the service come first, then those of the root
// namespace: a rule held elsewhere only serves the clients of its namespace.
// Among them, the rules that name the service win, else the wildcard ones
// that pin down the most of its host.
func drsFor(c *clusterView, ns, name string) []*unstructured.Unstructured {
	root := c.RootNS
	if root == "" {
		root = DefaultRootNS
	}
	for _, owner := range []string{ns, root} {
		var (
			out  []*unstructured.Unstructured
			best = -1
		)
		for _, dr := range c.DRs {
			if dr.GetNamespace() != owner {
				continue
			}
			host, _, _ := unstructured.NestedString(dr.Object, "spec", "host")
			rank := hostRank(host, owner, ns, name)
			switch {
			case rank < 0 || rank < best:
			case rank > best:
				best, out = rank, []*unstructured.Unstructured{dr}
			default:
				out = append(out, dr)
			}
		}
		if len(out) > 0 {
			return out
		}
	}

	return nil
}

// vsFor returns the VirtualServices of a cluster that name a service, as a
// host they serve or as the destination of a route.
func vsFor(c *clusterView, ns, name string) []*unstructured.Unstructured {
	var out []*unstructured.Unstructured
	for _, vs := range c.VSs {
		if vsRefersTo(vs, ns, name) {
			out = append(out, vs)
		}
	}

	return out
}

func vsRefersTo(vs *unstructured.Unstructured, ns, name string) bool {
	owner := vs.GetNamespace()
	hosts, _, _ := unstructured.NestedStringSlice(vs.Object, "spec", "hosts")
	if slices.ContainsFunc(hosts, func(h string) bool { return hostMatches(h, owner, ns, name) }) {
		return true
	}
	names := func(dst any) bool {
		dm, _ := dst.(map[string]any)
		h, _ := dm["host"].(string)

		return hostMatches(h, owner, ns, name)
	}
	for _, proto := range []string{"http", "tls", "tcp"} {
		routes, _, _ := unstructured.NestedSlice(vs.Object, "spec", proto)
		for _, r := range routes {
			rm, _ := r.(map[string]any)
			// Traffic is sent to what a route mirrors to as well.
			if names(rm["mirror"]) {
				return true
			}
			dests, _ := rm["route"].([]any)
			mirrors, _ := rm["mirrors"].([]any)
			for _, d := range append(dests, mirrors...) {
				dm, _ := d.(map[string]any)
				if names(dm["destination"]) {
					return true
				}
			}
		}
	}

	return false
}

// specHash is a stable digest of the spec of a resource: its metadata and
// status are not configuration.
func specHash(o *unstructured.Unstructured) string {
	spec, _, _ := unstructured.NestedMap(o.Object, "spec")
	bb, err := json.Marshal(spec)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(bb)

	return hex.EncodeToString(sum[:])[:12]
}

// signature identifies what a set of resources configures: which, and how.
func signature(oo []*unstructured.Unstructured) string {
	ss := make([]string, len(oo))
	for i, o := range oo {
		ss[i] = o.GetNamespace() + "/" + o.GetName() + "#" + specHash(o)
	}
	slices.Sort(ss)

	return strings.Join(ss, ",")
}

// classOf tells what failover a cluster has for a service, and if a locality
// failover lacks the outlier detection it needs to take effect. Detection in
// another scope or rule does not make up for it.
func classOf(drs []*unstructured.Unstructured) (class string, noOutlier bool) {
	var loc, out bool
	for _, dr := range drs {
		l, o, n := failoverOf(dr)
		loc, out, noOutlier = loc || l, out || o, noOutlier || n
	}
	switch {
	case loc:
		return failLocality, noOutlier
	case out:
		return failOutlier, false
	default:
		return failNone, false
	}
}

// buildServices tells what a cluster serves: its services, with their
// endpoints counted from the slices, and the localities of ready endpoints
// from the labels of the nodes.
func buildServices(svcs, eslices []*unstructured.Unstructured, nodes map[string]map[string]string) map[string]*serviceView {
	out := make(map[string]*serviceView, len(svcs))
	for _, s := range svcs {
		sv := &serviceView{Namespace: s.GetNamespace(), Name: s.GetName()}
		t, _, _ := unstructured.NestedString(s.Object, "spec", "type")
		sv.External = t == "ExternalName"
		sv.Local = exportedLocally(s)
		out[sv.Namespace+"/"+sv.Name] = sv
	}

	locs := make(map[*serviceView]map[string]struct{})
	for _, sl := range eslices {
		sv := out[sl.GetNamespace()+"/"+sl.GetLabels()[serviceNameKey]]
		if sv == nil {
			continue
		}
		eps, _, _ := unstructured.NestedSlice(sl.Object, "endpoints")
		for _, e := range eps {
			em, _ := e.(map[string]any)
			sv.Total++
			// An endpoint that states no readiness is ready, as for the API.
			if ready, ok, _ := unstructured.NestedBool(em, "conditions", "ready"); ok && !ready {
				continue
			}
			sv.Ready++
			if locs[sv] == nil {
				locs[sv] = make(map[string]struct{})
			}
			locs[sv][localityOf(em, nodes)] = struct{}{}
		}
	}
	for sv, set := range locs {
		sv.Localities = slices.Sorted(maps.Keys(set))
	}

	return out
}

// exportedLocally tells if a service is exported to its own namespace and
// nowhere else.
func exportedLocally(s *unstructured.Unstructured) bool {
	var local bool
	for _, m := range []map[string]string{s.GetLabels(), s.GetAnnotations()} {
		for _, k := range exportKeys {
			for _, v := range strings.Split(m[k], ",") {
				switch strings.TrimSpace(v) {
				case "":
				case ".":
					local = true
				default:
					return false
				}
			}
		}
	}

	return local
}

// localityOf is the "region/zone" of an endpoint, from its node, else from
// the zone the endpoint states ("/zone" with no region). It is blank if
// nothing is known.
func localityOf(ep map[string]any, nodes map[string]map[string]string) string {
	var region, zone string
	if n, _ := ep["nodeName"].(string); n != "" {
		region, zone = nodes[n][regionKey], nodes[n][zoneKey]
	}
	if zone == "" {
		zone, _ = ep["zone"].(string)
	}
	switch {
	case region != "" && zone != "":
		return region + "/" + zone
	case region != "":
		return region
	case zone != "":
		return "/" + zone
	default:
		return ""
	}
}

// compactLocalities writes localities as region/zones, the region that
// zones are named after left out of them: "us-east-1/a,b". Regions are
// joined by +.
func compactLocalities(ll []string) string {
	if len(ll) == 0 {
		return absentSlot
	}
	var (
		order []string
		zones = make(map[string][]string)
	)
	for _, l := range ll {
		if l == "" {
			l = unknownSlot
		}
		region, zone, _ := strings.Cut(l, "/")
		if _, ok := zones[region]; !ok {
			order = append(order, region)
		}
		if zone != "" {
			zones[region] = append(zones[region], strings.TrimPrefix(zone, region))
		}
	}
	parts := make([]string, len(order))
	for i, r := range order {
		switch {
		case r == "":
			// Zones of endpoints whose node has no region.
			parts[i] = strings.Join(zones[r], ",")
		case len(zones[r]) > 0:
			parts[i] = r + "/" + strings.Join(zones[r], ",")
		default:
			parts[i] = r
		}
	}

	return strings.Join(parts, "+")
}

// ComputeTraffic works out the traffic rows of the services of the clusters.
// The rows that are flagged come first.
func ComputeTraffic(cc []*clusterView) TrafficResult {
	keys := make(map[string]struct{})
	for _, c := range cc {
		for k := range c.Services {
			keys[k] = struct{}{}
		}
	}

	rows := make([]TrafficRow, 0, len(keys))
	for _, k := range slices.Sorted(maps.Keys(keys)) {
		rows = append(rows, rowOf(cc, k))
	}
	slices.SortStableFunc(rows, func(a, b TrafficRow) int {
		return cmp.Compare(b2i(b.Flagged()), b2i(a.Flagged()))
	})
	res := TrafficResult{Rows: rows, Total: len(rows)}
	for i := range rows {
		if rows[i].Flagged() {
			res.Flagged++
		}
	}
	format(res.Rows, len(cc))

	return res
}

func b2i(b bool) int {
	if b {
		return 1
	}

	return 0
}

func rowOf(cc []*clusterView, key string) TrafficRow {
	ns, name, _ := strings.Cut(key, "/")
	n := len(cc)
	c := cells{
		clusters: make([]string, n), endpoints: make([]string, n), localities: make([]string, n),
		failover: make([]string, n), vs: make([]string, n),
		held: make([]bool, n), rawLocs: make([][]string, n), ready: make([]int, n), total: make([]int, n),
	}
	var (
		present        int
		unread         bool
		drSigs, vsSigs = map[string]struct{}{}, map[string]struct{}{}
		flags          = map[string]bool{}
	)
	fill := func(i int, v string) {
		c.clusters[i], c.endpoints[i], c.localities[i], c.failover[i], c.vs[i] = v, v, v, v, v
	}
	for i, cl := range cc {
		sv := cl.Services[key]
		switch {
		case cl.Err != nil:
			unread = true
			fill(i, unknownSlot)
			continue
		case sv == nil:
			fill(i, absentSlot)
			continue
		}
		present++
		c.held[i] = true
		c.clusters[i] = cl.alias()
		c.ready[i], c.total[i], c.rawLocs[i] = sv.Ready, sv.Total, sv.Localities
		if sv.External {
			c.endpoints[i], c.localities[i] = "ext", absentSlot
			c.ready[i], c.total[i] = 0, 0
		} else {
			c.endpoints[i] = fmt.Sprintf("%d/%d", sv.Ready, sv.Total)
			c.localities[i] = compactLocalities(sv.Localities)
			if sv.Ready == 0 {
				flags[FlagNoEndpoints] = true
			}
		}
		flags[FlagGlobalOff] = flags[FlagGlobalOff] || sv.Local
		flags[FlagEWDown] = flags[FlagEWDown] || gatewayMissing(cc, i)

		drs, vss := drsFor(cl, ns, name), vsFor(cl, ns, name)
		class, noOutlier := classOf(drs)
		c.failover[i], c.vs[i] = class, strconv.Itoa(len(vss))
		flags[FlagNoOutlier] = flags[FlagNoOutlier] || noOutlier
		drSigs[signature(drs)] = struct{}{}
		vsSigs[signature(vss)] = struct{}{}
	}
	// A cluster that can't be read may hold the service too.
	flags[FlagSingleCluster] = present == 1 && !unread
	flags[FlagDRDrift] = len(drSigs) > 1
	flags[FlagVSDrift] = len(vsSigs) > 1

	row := TrafficRow{Namespace: ns, Name: name, cells: c}
	for _, f := range flagOrder {
		if flags[f] {
			row.Flags = append(row.Flags, f)
		}
	}

	return row
}

// gatewayMissing tells if a cluster lacks the east-west gateway its peers
// need to reach its endpoints. Peers of the same network reach them directly.
// Where the networks are not told, a gateway is needed if a peer runs one:
// the mesh then spans networks.
func gatewayMissing(cc []*clusterView, i int) bool {
	cl := cc[i]
	if cl.EW != ewDown {
		return false
	}
	for j, peer := range cc {
		if j == i || peer.Err != nil {
			continue
		}
		if cl.Network != "" && peer.Network != "" {
			if cl.Network != peer.Network {
				return true
			}
			continue
		}
		if peer.EW == ewUp {
			return true
		}
	}

	return false
}

// format writes the cells of the rows. With few clusters each cell tells
// every cluster, padded so the clusters line up from one row to the next;
// with many, it sums them up.
func format(rows []TrafficRow, clusters int) {
	if clusters > maxSlots {
		for i := range rows {
			summarize(&rows[i])
		}
		return
	}
	cols := []struct {
		get   func(*cells) []string
		set   func(*TrafficRow, string)
		right bool
		agree bool
	}{
		{func(c *cells) []string { return c.clusters }, func(r *TrafficRow, s string) { r.Clusters = s }, false, false},
		{func(c *cells) []string { return c.endpoints }, func(r *TrafficRow, s string) { r.Endpoints = s }, true, false},
		{func(c *cells) []string { return c.localities }, func(r *TrafficRow, s string) { r.Localities = s }, false, false},
		{func(c *cells) []string { return c.failover }, func(r *TrafficRow, s string) { r.Failover = s }, false, true},
		{func(c *cells) []string { return c.vs }, func(r *TrafficRow, s string) { r.VS = s }, true, true},
	}
	for _, col := range cols {
		// What is told per cluster is padded to the widest of its column.
		widths := make([]int, clusters)
		slots := make([][]string, len(rows))
		for i := range rows {
			slots[i] = col.get(&rows[i].cells)
			if col.agree && agreed(slots[i], rows[i].cells.held) != "" {
				slots[i] = nil
				continue
			}
			for j, s := range slots[i] {
				widths[j] = max(widths[j], len([]rune(s)))
			}
		}
		for i := range rows {
			if slots[i] == nil {
				col.set(&rows[i], agreed(col.get(&rows[i].cells), rows[i].cells.held))
				continue
			}
			padded := make([]string, len(slots[i]))
			for j, s := range slots[i] {
				pad := strings.Repeat(" ", widths[j]-len([]rune(s)))
				if col.right {
					padded[j] = pad + s
				} else {
					padded[j] = s + pad
				}
			}
			col.set(&rows[i], strings.TrimRight(strings.Join(padded, "|"), " "))
		}
	}
}

// agreed returns what every cluster holding the service says, or "" if they
// differ or none holds it.
func agreed(slots []string, held []bool) string {
	var v string
	for i, s := range slots {
		if !held[i] {
			continue
		}
		if v != "" && s != v {
			return ""
		}
		v = s
	}

	return v
}

// summarize sums up the cells of a row for a fleet too big to tell apart.
func summarize(r *TrafficRow) {
	c := &r.cells
	var (
		held, up, ready, total int
		regions, zones         = map[string]struct{}{}, map[string]struct{}{}
		fails                  = map[string]int{}
		minVS, maxVS           = -1, 0
	)
	for i, h := range c.held {
		if !h {
			continue
		}
		held++
		ready += c.ready[i]
		total += c.total[i]
		if c.ready[i] > 0 {
			up++
		}
		for _, l := range c.rawLocs[i] {
			region, _, _ := strings.Cut(l, "/")
			regions[region] = struct{}{}
			zones[l] = struct{}{}
		}
		fails[c.failover[i]]++
		n, _ := strconv.Atoi(c.vs[i])
		maxVS = max(maxVS, n)
		if minVS < 0 || n < minVS {
			minVS = n
		}
	}
	r.Clusters = fmt.Sprintf("%d/%d", held, len(c.held))
	r.Endpoints = fmt.Sprintf("%d/%d (%d/%d up)", ready, total, up, held)
	switch {
	case len(zones) == 0:
		r.Localities = absentSlot
	case len(zones) == 1:
		r.Localities = fmt.Sprintf("%d region, 1 zone", len(regions))
	default:
		r.Localities = fmt.Sprintf("%d regions, %d zones", len(regions), len(zones))
	}

	classes := slices.SortedFunc(maps.Keys(fails), func(a, b string) int {
		return cmp.Or(cmp.Compare(fails[b], fails[a]), cmp.Compare(a, b))
	})
	if len(classes) == 1 {
		r.Failover = classes[0]
	} else {
		parts := make([]string, len(classes))
		for i, k := range classes {
			parts[i] = fmt.Sprintf("%s:%d", k, fails[k])
		}
		r.Failover = strings.Join(parts, " ")
	}
	if minVS == maxVS || held == 0 {
		r.VS = strconv.Itoa(max(minVS, 0))
	} else {
		r.VS = fmt.Sprintf("%d-%d", minVS, maxVS)
	}
}

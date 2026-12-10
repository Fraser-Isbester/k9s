// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"net/http"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// HandleProxy serves what the API server would proxy to a service; service is the
// URL segment, e.g. "http:prometheus-operated:9090". The handler sees the path
// that follows /proxy. Denied "get services/proxy" answers 403, and a service
// nobody handles answers 503, as one without ready endpoints does.
func (c *Cluster) HandleProxy(ns, service string, h http.Handler) {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.proxies == nil {
		c.proxies = make(map[string]http.Handler)
	}
	c.proxies[key(ns, service)] = h
}

// HandlePodProxy serves what the API server would proxy to a pod, whatever
// the port and scheme it is reached by: the handler sees the path that follows
// /proxy. Denied "get pods/proxy" answers 403, and a pod nobody handles
// answers 503, as one whose proxy does not answer does.
func (c *Cluster) HandlePodProxy(ns, pod string, h http.Handler) {
	c.mx.Lock()
	defer c.mx.Unlock()

	if c.podProxies == nil {
		c.podProxies = make(map[string]http.Handler)
	}
	c.podProxies[key(ns, pod)] = h
}

const (
	prefixAPI = "api"
	resPods   = "pods"
)

// podOfSegment is the name of the pod of the segment of a pod proxy URL, which
// is [scheme:]name[:port].
func podOfSegment(seg string) string {
	parts := strings.Split(seg, ":")
	switch len(parts) {
	case 1:
		return parts[0]
	case 2:
		if parts[0] == "http" || parts[0] == "https" {
			return parts[1]
		}

		return parts[0]
	default:
		return parts[1]
	}
}

// serveProxy answers /api/v1/namespaces/<ns>/services/<service>/proxy/<path>,
// and the same for pods.
func (c *Cluster) serveProxy(w http.ResponseWriter, r *http.Request, segs []string) bool {
	if len(segs) < 7 || segs[0] != prefixAPI || segs[1] != verV1 || segs[2] != "namespaces" || segs[6] != "proxy" {
		return false
	}
	var resource string
	switch segs[4] {
	case "services", resPods:
		resource = segs[4]
	default:
		return false
	}
	ns, name := segs[3], segs[5]
	if resource == resPods {
		name = podOfSegment(name)
	}

	verb := strings.ToLower(r.Method)

	c.mx.Lock()
	var denied bool
	for _, k := range []string{verb + "/" + resource + "/proxy", "*/" + resource + "/proxy", verb + "/*", "*/*"} {
		if _, ok := c.denied[k]; ok {
			denied = true
		}
	}
	proxies := c.proxies
	if resource == resPods {
		proxies = c.podProxies
	}
	h := proxies[key(ns, name)]
	c.mx.Unlock()

	switch {
	case denied:
		status(w, http.StatusForbidden, metav1.StatusReasonForbidden, resource+"/proxy is forbidden in namespace "+ns)
	case h == nil:
		status(w, http.StatusServiceUnavailable, metav1.StatusReasonServiceUnavailable, "no endpoints available for "+resource+" "+name)
	default:
		r2 := r.Clone(r.Context())
		r2.URL.Path = "/" + strings.Join(segs[7:], "/")
		h.ServeHTTP(w, r2)
	}

	return true
}

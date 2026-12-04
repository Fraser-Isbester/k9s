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

const prefixAPI = "api"

// serveProxy answers /api/v1/namespaces/<ns>/services/<service>/proxy/<path>.
func (c *Cluster) serveProxy(w http.ResponseWriter, r *http.Request, segs []string) bool {
	if len(segs) < 7 || segs[0] != prefixAPI || segs[1] != verV1 || segs[2] != "namespaces" || segs[4] != "services" || segs[6] != "proxy" {
		return false
	}
	ns, svc := segs[3], segs[5]

	verb := strings.ToLower(r.Method)

	c.mx.Lock()
	var denied bool
	for _, k := range []string{verb + "/services/proxy", "*/services/proxy", verb + "/*", "*/*"} {
		if _, ok := c.denied[k]; ok {
			denied = true
		}
	}
	h := c.proxies[key(ns, svc)]
	c.mx.Unlock()

	switch {
	case denied:
		status(w, http.StatusForbidden, metav1.StatusReasonForbidden, "services/proxy is forbidden in namespace "+ns)
	case h == nil:
		status(w, http.StatusServiceUnavailable, metav1.StatusReasonServiceUnavailable, "no endpoints available for service "+svc)
	default:
		r2 := r.Clone(r.Context())
		r2.URL.Path = "/" + strings.Join(segs[7:], "/")
		h.ServeHTTP(w, r2)
	}

	return true
}

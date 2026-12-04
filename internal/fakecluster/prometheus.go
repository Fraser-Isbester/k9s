// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// SetPrometheus answers /api/v1/query through the service proxy. fn gets the
// query and returns the HTTP status and the body to send back.
func (c *Cluster) SetPrometheus(ns, service string, fn func(query string) (status int, body string)) {
	c.HandleProxy(ns, service, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/query" {
			http.NotFound(w, r)
			return
		}
		code, body := fn(r.URL.Query().Get("query"))
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_, _ = w.Write([]byte(body))
	}))
}

// PromSample is a sample of an instant vector. Value is sent as is, so it can
// be NaN or +Inf.
type PromSample struct {
	Labels map[string]string
	Value  string
}

// PromVector renders a successful instant vector evaluated at at.
func PromVector(at time.Time, ss ...PromSample) string {
	result := make([]any, len(ss))
	for i, s := range ss {
		lbl := s.Labels
		if lbl == nil {
			lbl = map[string]string{}
		}
		result[i] = map[string]any{"metric": lbl, "value": []any{float64(at.UnixMilli()) / 1000, s.Value}}
	}
	raw, _ := json.Marshal(map[string]any{
		keyStatus: "success",
		"data":    map[string]any{"resultType": "vector", "result": result},
	})

	return string(raw)
}

// PromError renders the error envelope of the Prometheus API.
func PromError(errType, msg string) string {
	raw, _ := json.Marshal(map[string]any{keyStatus: "error", "errorType": errType, "error": msg})

	return string(raw)
}

const keyStatus = "status"

var mxGV = schema.GroupVersion{Group: "metrics.k8s.io", Version: "v1beta1"}

// EnableMetricsServer serves metrics.k8s.io/v1beta1 pods and nodes, as a
// metrics-server would.
func (c *Cluster) EnableMetricsServer() {
	verbs := metav1.Verbs{"get", "list"}
	c.AddResource(metav1.APIResource{Name: "pods", Kind: "PodMetrics", Namespaced: true, Verbs: verbs}, mxGV)
	c.AddResource(metav1.APIResource{Name: "nodes", Kind: "NodeMetrics", Verbs: verbs}, mxGV)
}

// SetPodMetrics stores a pod's metrics: the usage of each container, CPU in
// millicores and memory in bytes.
func (c *Cluster) SetPodMetrics(ns, pod string, cpuMilli, memBytes map[string]int64) {
	o := NewObject(mxGV.String(), "PodMetrics", ns, pod)
	cc := make([]any, 0, len(cpuMilli))
	for name, cpu := range cpuMilli {
		cc = append(cc, map[string]any{"name": name, "usage": usage(cpu, memBytes[name])})
	}
	o.Object["timestamp"] = time.Now().UTC().Format(time.RFC3339)
	o.Object["window"] = "30s"
	o.Object["containers"] = cc
	c.Add(o)
}

// SetNodeMetrics stores a node's metrics.
func (c *Cluster) SetNodeMetrics(node string, cpuMilli, memBytes int64) {
	o := NewObject(mxGV.String(), "NodeMetrics", "", node)
	o.Object["timestamp"] = time.Now().UTC().Format(time.RFC3339)
	o.Object["window"] = "30s"
	o.Object["usage"] = usage(cpuMilli, memBytes)
	c.Add(o)
}

func usage(cpuMilli, memBytes int64) map[string]any {
	return map[string]any{"cpu": fmt.Sprintf("%dm", cpuMilli), "memory": strconv.FormatInt(memBytes, 10)}
}

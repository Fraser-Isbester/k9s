// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"fmt"
	"io"
	"net/http"

	autoscalingv1 "k8s.io/api/autoscaling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/scheme"
)

const (
	subScale = "scale"
	subLog   = "log"

	// logLine is what every log request is answered with.
	logLine = "a log line\n"
)

// serveSub serves the few subresources tests need: scale (get, update), log
// (get; see AppendLog) and port-forward (post; see servePortForward).
func (c *Cluster) serveSub(w http.ResponseWriter, r *http.Request, gvr schema.GroupVersionResource, ns, name, sub string) {
	switch {
	case sub == subScale && (r.Method == http.MethodGet || r.Method == http.MethodPut):
		c.serveScale(w, r, gvr, ns, name)
	case sub == subLog && r.Method == http.MethodGet:
		c.serveLog(w, r, gvr, ns, name)
	case sub == subPortForward && (r.Method == http.MethodPost || r.Method == http.MethodGet):
		c.servePortForward(w, r)
	default:
		status(w, http.StatusNotFound, metav1.StatusReasonNotFound, fmt.Sprintf("subresource %s of %s is not supported", sub, gvr.Resource))
	}
}

func (c *Cluster) serveScale(w http.ResponseWriter, r *http.Request, gvr schema.GroupVersionResource, ns, name string) {
	cur, ok := c.Get(gvr, ns, name)
	if !ok {
		notFound(w, gvr, name)
		return
	}

	if r.Method == http.MethodPut {
		// Typed clients may send protobuf, so don't assume json here.
		body, err := io.ReadAll(r.Body)
		if err != nil {
			status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, err.Error())
			return
		}
		obj, _, err := scheme.Codecs.UniversalDeserializer().Decode(body, nil, nil)
		sc, ok := obj.(*autoscalingv1.Scale)
		if err != nil || !ok {
			status(w, http.StatusBadRequest, metav1.StatusReasonBadRequest, "not a valid Scale")
			return
		}
		cur = cur.DeepCopy()
		if err := unstructured.SetNestedField(cur.Object, int64(sc.Spec.Replicas), "spec", "replicas"); err != nil {
			status(w, http.StatusInternalServerError, metav1.StatusReasonInternalError, err.Error())
			return
		}
		if !dryRun(r) {
			c.Update(cur)
		}
	}

	replicas, _, _ := unstructured.NestedInt64(cur.Object, "spec", "replicas")
	reply(w, http.StatusOK, autoscalingv1.Scale{
		TypeMeta:   metav1.TypeMeta{Kind: "Scale", APIVersion: "autoscaling/v1"},
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Spec:       autoscalingv1.ScaleSpec{Replicas: int32(replicas)},
	})
}

// protobufMagic starts every protobuf encoded kubernetes object.
var protobufMagic = []byte("k8s\x00")

// decodeTyped decodes a protobuf encoded built-in object into o.
func decodeTyped(body []byte, o *unstructured.Unstructured) error {
	obj, gvk, err := scheme.Codecs.UniversalDeserializer().Decode(body, nil, nil)
	if err != nil {
		return err
	}
	obj.GetObjectKind().SetGroupVersionKind(*gvk)
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	if err != nil {
		return err
	}
	o.Object = m

	return nil
}

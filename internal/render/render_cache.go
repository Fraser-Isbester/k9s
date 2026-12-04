// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import (
	"time"

	"github.com/derailed/k9s/internal/model1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

var (
	_ model1.Keyed   = (*PodWithMetrics)(nil)
	_ model1.Keyed   = (*NodeWithMetrics)(nil)
	_ model1.Expirer = (*Pod)(nil)
	_ model1.Expirer = Job{}
	_ model1.Expirer = CronJob{}
)

// RenderKey tells which version of the pod, of its metrics and of what is
// known of its GPUs, a row shows.
func (p *PodWithMetrics) RenderKey() (id string, k model1.RenderKey, ok bool) {
	id, k, ok = model1.UnstructuredKey(p.Raw)
	if ok && (p.MX != nil || p.GPUCols) {
		d := newDigest()
		if p.MX != nil {
			for i := range p.MX.Containers {
				d.str(p.MX.Containers[i].Name).quantity(p.MX.Containers[i].Usage.Cpu(), resource.Nano).
					quantity(p.MX.Containers[i].Usage.Memory(), resource.Scale(0))
			}
		}
		k.Aux = d.podGPU(p).sum()
	}

	return id, k, ok
}

// RenderKey tells which version of the node, of its metrics, of its pod count
// and of what is known of its GPUs, a row shows.
func (n *NodeWithMetrics) RenderKey() (id string, k model1.RenderKey, ok bool) {
	id, k, ok = model1.UnstructuredKey(n.Raw)
	if ok {
		d := newDigest().int(int64(n.PodCount))
		if n.MX != nil {
			d.int(1).quantity(n.MX.Usage.Cpu(), resource.Nano).quantity(n.MX.Usage.Memory(), resource.Scale(0))
		}
		k.Aux = d.nodeGPU(n).sum()
	}

	return id, k, ok
}

// digest hashes values, FNV-1a style.
type digest uint64

const (
	fnvOffset = 14695981039346656037
	fnvPrime  = 1099511628211
)

func newDigest() *digest {
	d := digest(fnvOffset)

	return &d
}

func (d *digest) byte(b byte) {
	*d = (*d ^ digest(b)) * fnvPrime
}

func (d *digest) int(v int64) *digest {
	for range 8 {
		d.byte(byte(v))
		v >>= 8
	}

	return d
}

func (d *digest) str(s string) *digest {
	for i := range len(s) {
		d.byte(s[i])
	}
	d.byte(0)

	return d
}

func (d *digest) quantity(q *resource.Quantity, scale resource.Scale) *digest {
	return d.int(q.ScaledValue(scale))
}

func (d *digest) sum() uint64 {
	return uint64(*d)
}

// Expires tells when the age and the last restart of a pod read differently.
func (p *Pod) Expires(o any, now time.Time) time.Time {
	pwm, ok := o.(*PodWithMetrics)
	if !ok || !p.specs.isEmpty() {
		return now
	}
	exp := model1.AgeExpiry(pwm.Raw.GetCreationTimestamp().Time, now)

	return earliest(exp, model1.AgeExpiry(lastRestart(pwm.Raw), now))
}

// lastRestart returns when the last container of the pod terminated.
func lastRestart(pod *unstructured.Unstructured) time.Time {
	var latest time.Time
	cc, _, _ := unstructured.NestedSlice(pod.Object, "status", "containerStatuses")
	for _, c := range cc {
		cs, ok := c.(map[string]any)
		if !ok {
			continue
		}
		ts, _, _ := unstructured.NestedString(cs, "lastState", "terminated", "finishedAt")
		if t, err := time.Parse(time.RFC3339, ts); err == nil && t.After(latest) {
			latest = t
		}
	}

	return latest
}

// Expires tells when the age of a job reads differently.
func (j Job) Expires(o any, now time.Time) time.Time {
	raw, ok := o.(*unstructured.Unstructured)
	if !ok || !j.specs.isEmpty() {
		return now
	}

	return model1.AgeExpiry(raw.GetCreationTimestamp().Time, now)
}

// Expires tells when the age and the last schedule of a cron job read
// differently.
func (c CronJob) Expires(o any, now time.Time) time.Time {
	raw, ok := o.(*unstructured.Unstructured)
	if !ok || !c.specs.isEmpty() {
		return now
	}
	exp := model1.AgeExpiry(raw.GetCreationTimestamp().Time, now)
	ts, _, _ := unstructured.NestedString(raw.Object, "status", "lastScheduleTime")
	if t, err := time.Parse(time.RFC3339, ts); err == nil {
		exp = earliest(exp, model1.AgeExpiry(t, now))
	}

	return exp
}

// earliest returns the first of two expiry times, a zero one being none.
func earliest(a, b time.Time) time.Time {
	switch {
	case a.IsZero():
		return b
	case b.IsZero() || a.Before(b):
		return a
	}

	return b
}

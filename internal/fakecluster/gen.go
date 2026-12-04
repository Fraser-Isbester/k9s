// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster

import (
	"fmt"
	"math/rand"
	"strconv"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
)

const (
	phaseRunning = "Running"
	keyAPI       = "api"
	keyStatus    = "status"
	keyType      = "type"
	keyName      = "name"
	keyCPU       = "cpu"
	keyMemory    = "memory"
)

var (
	genImages = []string{
		"nginx:1.27", "redis:7.4", "postgres:16", "busybox:1.36", "envoyproxy/envoy:v1.31", "quay.io/prometheus/prometheus:v2.55",
	}
	genPhases = []string{phaseRunning, phaseRunning, phaseRunning, phaseRunning, phaseRunning, "Pending", "Succeeded"}
)

// GenPods returns n realistic pods spread over the given number of namespaces.
// They carry one to three containers with requests, limits and statuses,
// restarts, conditions, labels, owner references and creation times between a
// minute and 400 days old. The same seed yields the same pods. Add them to a
// cluster, or hand them straight to a renderer.
func GenPods(n, namespaces int, seed int64) []*unstructured.Unstructured {
	if namespaces < 1 {
		namespaces = 1
	}
	rnd := rand.New(rand.NewSource(seed)) //nolint:gosec // reproducible test data.
	now := time.Now()
	pods := make([]*unstructured.Unstructured, 0, n)
	for i := range n {
		ns := fmt.Sprintf("ns-%02d", i%namespaces)
		p := Pod(ns, fmt.Sprintf("app-%05d-%s", i, genSuffix(rnd)))
		age := time.Minute + time.Duration(rnd.Int63n(int64(400*24*time.Hour-time.Minute)))
		p.SetCreationTimestamp(metav1.NewTime(now.Add(-age)))
		p.SetUID(uidOf(i))
		p.SetResourceVersion(strconv.Itoa(1000 + i))
		p.SetLabels(map[string]string{
			"app":     fmt.Sprintf("app-%d", i%97),
			"tier":    []string{"web", keyAPI, "db"}[i%3],
			"version": "v" + strconv.Itoa(1+i%4),
		})
		p.SetOwnerReferences([]metav1.OwnerReference{{
			APIVersion: "apps/v1", Kind: "ReplicaSet", Name: fmt.Sprintf("app-%d-%s", i%97, genSuffix(rnd)), UID: uidOf(100000 + i%97),
		}})

		cc := 1 + rnd.Intn(3)
		containers, statuses := make([]any, 0, cc), make([]any, 0, cc)
		for c := range cc {
			name := "c" + strconv.Itoa(c)
			containers = append(containers, map[string]any{
				keyName: name,
				"image": genImages[rnd.Intn(len(genImages))],
				"resources": map[string]any{
					"requests": map[string]any{keyCPU: strconv.Itoa(50+rnd.Intn(450)) + "m", keyMemory: strconv.Itoa(64+rnd.Intn(960)) + "Mi"},
					"limits":   map[string]any{keyCPU: strconv.Itoa(500+rnd.Intn(1500)) + "m", keyMemory: strconv.Itoa(1+rnd.Intn(4)) + "Gi"},
				},
			})
			statuses = append(statuses, containerStatus(name, rnd, now, age))
		}
		phase := genPhases[rnd.Intn(len(genPhases))]
		ready := "True"
		if phase != phaseRunning {
			ready = "False"
		}
		p.Object["spec"] = map[string]any{
			"nodeName":           fmt.Sprintf("node-%03d", i%50),
			"serviceAccountName": "default",
			"containers":         containers,
		}
		p.Object[keyStatus] = map[string]any{
			"phase":             phase,
			"podIP":             fmt.Sprintf("10.%d.%d.%d", i%250, (i/250)%250, 1+i%250),
			"qosClass":          []string{"Burstable", "BestEffort", "Guaranteed"}[i%3],
			"conditions":        []any{map[string]any{keyType: "Ready", keyStatus: ready}, map[string]any{keyType: "PodScheduled", keyStatus: "True"}},
			"containerStatuses": statuses,
		}
		pods = append(pods, p)
	}

	return pods
}

func containerStatus(name string, rnd *rand.Rand, now time.Time, age time.Duration) map[string]any {
	cs := map[string]any{
		"name":         name,
		"ready":        true,
		"restartCount": int64(0),
		"state":        map[string]any{"running": map[string]any{"startedAt": now.Add(-age / 2).UTC().Format(time.RFC3339)}},
	}
	if rnd.Intn(5) == 0 {
		cs["restartCount"] = int64(1 + rnd.Intn(30))
		cs["lastState"] = map[string]any{"terminated": map[string]any{
			"exitCode":   int64(137),
			"reason":     "OOMKilled",
			"finishedAt": now.Add(-age / 3).UTC().Format(time.RFC3339),
		}}
	}

	return cs
}

// MutatePod changes a pod the way a running workload does: it restarts a
// container, may flip the pod phase, and bumps the resource version. i tells
// which mutation this is, so successive calls give different results.
func MutatePod(p *unstructured.Unstructured, i int) {
	rv, _ := strconv.Atoi(p.GetResourceVersion())
	p.SetResourceVersion(strconv.Itoa(rv + 1 + i%7))

	cc, found, _ := unstructured.NestedSlice(p.Object, keyStatus, "containerStatuses")
	if found && len(cc) > 0 {
		cs, _ := cc[0].(map[string]any)
		n, _ := cs["restartCount"].(int64)
		cs["restartCount"] = n + 1
		cc[0] = cs
		_ = unstructured.SetNestedSlice(p.Object, cc, keyStatus, "containerStatuses")
	}
	phase := genPhases[(i+len(p.GetName()))%len(genPhases)]
	_ = unstructured.SetNestedField(p.Object, phase, keyStatus, "phase")
}

// GenWidgets returns n widgets of the example.com/v1 CRD, see AddCRD, spread
// over a few namespaces.
func GenWidgets(n int) []*unstructured.Unstructured {
	ww := make([]*unstructured.Unstructured, 0, n)
	now := time.Now()
	for i := range n {
		w := NewObject("example.com/v1", "Widget", fmt.Sprintf("ns-%02d", i%4), fmt.Sprintf("widget-%05d", i))
		w.SetCreationTimestamp(metav1.NewTime(now.Add(-time.Duration(1+i%5000) * time.Minute)))
		w.SetUID(uidOf(200000 + i))
		w.SetResourceVersion(strconv.Itoa(1000 + i))
		w.Object["spec"] = map[string]any{"size": int64(i % 10), "color": []string{"red", "green", "blue"}[i%3]}
		ww = append(ww, w)
	}

	return ww
}

func uidOf(i int) types.UID {
	return types.UID(fmt.Sprintf("00000000-0000-0000-0000-%012d", i))
}

func genSuffix(rnd *rand.Rand) string {
	const letters = "bcdfghjklmnpqrstvwxz2456789"
	b := make([]byte, 5)
	for i := range b {
		b[i] = letters[rnd.Intn(len(letters))]
	}

	return string(b)
}

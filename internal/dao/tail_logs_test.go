// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao_test

import (
	"context"
	"testing"
	"time"

	"github.com/derailed/k9s/internal"
	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/yaml"
)

// noLogConn denies log access so no api server is ever dialed.
type noLogConn struct{ *conn }

func (noLogConn) CanI(string, *client.GVR, string, []string) (bool, error) { return false, nil }

// logFactory is a dao.Factory that is NOT a *watch.Factory.
type logFactory struct{ podFactory }

func (logFactory) Client() client.Connection { return noLogConn{makeConn()} }

func (f logFactory) Get(gvr *client.GVR, fqn string, wait bool, sel labels.Selector) (runtime.Object, error) {
	if gvr != client.DsGVR {
		return f.podFactory.Get(gvr, fqn, wait, sel)
	}
	var m map[string]any
	if err := yaml.Unmarshal([]byte(`apiVersion: apps/v1
kind: DaemonSet
metadata:
  name: fred
  namespace: blee
spec:
  selector:
    matchLabels:
      blee: duh
`), &m); err != nil {
		return nil, err
	}

	return &unstructured.Unstructured{Object: m}, nil
}

func (f logFactory) List(gvr *client.GVR, _ string, wait bool, sel labels.Selector) ([]runtime.Object, error) {
	o, err := f.podFactory.Get(gvr, "blee/fred", wait, sel)
	if err != nil {
		return nil, err
	}

	return []runtime.Object{o}, nil
}

func TestPodTailLogsWithInterfaceFactory(t *testing.T) {
	var p dao.Pod
	p.Init(logFactory{}, client.PodGVR)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, internal.KeyFactory, dao.Factory(logFactory{}))

	cc, err := p.TailLogs(ctx, &dao.LogOptions{Path: "blee/fred"})
	require.NoError(t, err)
	assert.Len(t, cc, 1)
}

func TestPodTailLogsNoFactory(t *testing.T) {
	var p dao.Pod
	p.Init(logFactory{}, client.PodGVR)

	_, err := p.TailLogs(context.Background(), &dao.LogOptions{Path: "blee/fred"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no factory in context")
}

func TestDaemonSetTailLogsWithInterfaceFactory(t *testing.T) {
	var d dao.DaemonSet
	d.Init(logFactory{}, client.DsGVR)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ctx = context.WithValue(ctx, internal.KeyFactory, dao.Factory(logFactory{}))

	cc, err := d.TailLogs(ctx, &dao.LogOptions{Path: "blee/fred"})
	require.NoError(t, err)
	assert.Len(t, cc, 1)
}

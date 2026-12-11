// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package dao_test

import (
	"testing"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/dao"
	"github.com/derailed/k9s/internal/watch"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/informers"
)

type podListerFactory struct {
	objs map[string]runtime.Object
	pods []*v1.Pod
}

func (f *podListerFactory) Client() client.Connection { return nil }
func (f *podListerFactory) Get(_ *client.GVR, path string, _ bool, _ labels.Selector) (runtime.Object, error) {
	return f.objs[path], nil
}
func (f *podListerFactory) List(gvr *client.GVR, ns string, _ bool, sel labels.Selector) ([]runtime.Object, error) {
	if gvr != client.PodGVR {
		return nil, nil
	}
	var out []runtime.Object
	for _, p := range f.pods {
		if p.Namespace != ns {
			continue
		}
		if !sel.Matches(labels.Set(p.Labels)) {
			continue
		}
		u, err := runtime.DefaultUnstructuredConverter.ToUnstructured(p)
		if err != nil {
			return nil, err
		}
		out = append(out, &unstructured.Unstructured{Object: u})
	}
	return out, nil
}
func (f *podListerFactory) ForResource(string, *client.GVR) (informers.GenericInformer, error) {
	return nil, nil
}
func (f *podListerFactory) CanForResource(string, *client.GVR, []string) (informers.GenericInformer, error) {
	return nil, nil
}
func (f *podListerFactory) WaitForCacheSync()              {}
func (f *podListerFactory) DeleteForwarder(string) error   { return nil }
func (f *podListerFactory) Forwarders() watch.Forwarders   { return nil }

func toUnstructured(t *testing.T, obj any) *unstructured.Unstructured {
	t.Helper()
	m, err := runtime.DefaultUnstructuredConverter.ToUnstructured(obj)
	require.NoError(t, err)
	return &unstructured.Unstructured{Object: m}
}

func TestPodListerWorkloadsAndServices(t *testing.T) {
	fac := &podListerFactory{
		objs: map[string]runtime.Object{
			"ns/web-dp": toUnstructured(t, &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web-dp"},
				Spec: appsv1.DeploymentSpec{
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "web"}},
				},
			}),
			"ns/empty-dp": toUnstructured(t, &appsv1.Deployment{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "empty-dp"},
			}),
			"ns/db-sts": toUnstructured(t, &appsv1.StatefulSet{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "db-sts"},
				Spec: appsv1.StatefulSetSpec{
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "db"}},
				},
			}),
			"ns/agent-ds": toUnstructured(t, &appsv1.DaemonSet{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "agent-ds"},
				Spec: appsv1.DaemonSetSpec{
					Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "agent"}},
				},
			}),
			"ns/web-svc": toUnstructured(t, &v1.Service{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web-svc"},
				Spec:       v1.ServiceSpec{Selector: map[string]string{"app": "web"}},
			}),
			"ns/headless-svc": toUnstructured(t, &v1.Service{
				ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "headless-svc"},
			}),
		},
		pods: []*v1.Pod{
			{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web-1", Labels: map[string]string{"app": "web"}}},
			{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "web-2", Labels: map[string]string{"app": "web"}}},
			{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "db-0", Labels: map[string]string{"app": "db"}}},
			{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "agent-a", Labels: map[string]string{"app": "agent"}}},
			{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "unrelated", Labels: map[string]string{"app": "other"}}},
		},
	}

	var dp dao.Deployment
	dp.Init(fac, client.DpGVR)
	pods, err := dp.Pods("ns/web-dp")
	require.NoError(t, err)
	assert.Equal(t, []string{"ns/web-1", "ns/web-2"}, pods)
	_, err = dp.Pods("ns/empty-dp")
	assert.Error(t, err)

	var sts dao.StatefulSet
	sts.Init(fac, client.StsGVR)
	pods, err = sts.Pods("ns/db-sts")
	require.NoError(t, err)
	assert.Equal(t, []string{"ns/db-0"}, pods)

	var ds dao.DaemonSet
	ds.Init(fac, client.DsGVR)
	pods, err = ds.Pods("ns/agent-ds")
	require.NoError(t, err)
	assert.Equal(t, []string{"ns/agent-a"}, pods)

	var svc dao.Service
	svc.Init(fac, client.SvcGVR)
	pods, err = svc.Pods("ns/web-svc")
	require.NoError(t, err)
	assert.Equal(t, []string{"ns/web-1", "ns/web-2"}, pods)
	_, err = svc.Pods("ns/headless-svc")
	assert.Error(t, err)
}

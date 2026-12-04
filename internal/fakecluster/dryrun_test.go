// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package fakecluster_test

import (
	"testing"

	"github.com/derailed/k9s/internal/fakecluster"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

func TestDryRunLeavesTheStoreAlone(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "east"})
	c.Add(fakecluster.Pod("default", "keep"))
	conn := connect(t, fakecluster.Kubeconfig(t, c), "east")
	dyn, err := conn.DynDial()
	require.NoError(t, err)
	pods := dyn.Resource(podRes).Namespace("default")
	dry := []string{metav1.DryRunAll}

	_, err = pods.Create(t.Context(), fakecluster.Pod("default", "ghost"), metav1.CreateOptions{DryRun: dry})
	require.NoError(t, err)
	_, ok := c.Get(podRes, "default", "ghost")
	assert.False(t, ok, "create")

	_, err = pods.Patch(t.Context(), "keep", types.MergePatchType, []byte(`{"metadata":{"labels":{"a":"b"}}}`), metav1.PatchOptions{DryRun: dry})
	require.NoError(t, err)
	o, _ := c.Get(podRes, "default", "keep")
	assert.Empty(t, o.GetLabels(), "patch")

	require.NoError(t, pods.Delete(t.Context(), "keep", metav1.DeleteOptions{DryRun: dry}))
	_, ok = c.Get(podRes, "default", "keep")
	assert.True(t, ok, "delete")

	require.NoError(t, pods.Delete(t.Context(), "keep", metav1.DeleteOptions{}))
	_, ok = c.Get(podRes, "default", "keep")
	assert.False(t, ok)
}

func TestApplyCreatesThenMerges(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "east"})
	conn := connect(t, fakecluster.Kubeconfig(t, c), "east")
	dyn, err := conn.DynDial()
	require.NoError(t, err)
	pods := dyn.Resource(podRes).Namespace("default")

	body := func(label string) []byte {
		o := fakecluster.Pod("default", "applied")
		o.SetLabels(map[string]string{"v": label})
		raw, merr := o.MarshalJSON()
		require.NoError(t, merr)

		return raw
	}
	_, err = pods.Patch(t.Context(), "applied", types.ApplyPatchType, body("1"), metav1.PatchOptions{FieldManager: "test"})
	require.NoError(t, err)
	o, ok := c.Get(podRes, "default", "applied")
	require.True(t, ok)
	assert.Equal(t, "1", o.GetLabels()["v"])

	_, err = pods.Patch(t.Context(), "applied", types.ApplyPatchType, body("2"), metav1.PatchOptions{FieldManager: "test"})
	require.NoError(t, err)
	o, _ = c.Get(podRes, "default", "applied")
	assert.Equal(t, "2", o.GetLabels()["v"])
}

func TestFieldSelectorsReadNestedFields(t *testing.T) {
	c := fakecluster.New(t, fakecluster.Options{Name: "east"})
	c.AddResource(metav1.APIResource{Name: "events", Kind: "Event", Namespaced: true}, schema.GroupVersion{Version: "v1"})
	mk := func(name, obj string) *unstructured.Unstructured {
		o := fakecluster.NewObject("v1", "Event", "default", name)
		o.Object["involvedObject"] = map[string]any{"name": obj}

		return o
	}
	c.Add(mk("a", "pod-a"), mk("b", "pod-b"))
	conn := connect(t, fakecluster.Kubeconfig(t, c), "east")
	dyn, err := conn.DynDial()
	require.NoError(t, err)

	ll, err := dyn.Resource(schema.GroupVersionResource{Version: "v1", Resource: "events"}).Namespace("default").
		List(t.Context(), metav1.ListOptions{FieldSelector: "involvedObject.name=pod-b"})
	require.NoError(t, err)
	require.Len(t, ll.Items, 1)
	assert.Equal(t, "b", ll.Items[0].GetName())
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"strings"

	"github.com/pmezard/go-difflib/difflib"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// noisyFields change on every write and say nothing about the change itself.
var noisyFields = [][]string{
	{keyMetadata, "resourceVersion"},
	{keyMetadata, "generation"},
	{keyMetadata, "uid"},
	{keyMetadata, "creationTimestamp"},
	{keyMetadata, "selfLink"},
	{keyMetadata, "annotations", "deployment.kubernetes.io/revision"},
	{"status"},
}

// preview returns an object as redacted YAML without the fields that always differ.
func (r *Registry) preview(o *unstructured.Unstructured) string {
	c := o.DeepCopy()
	r.redactObject(c, false)
	for _, path := range noisyFields {
		unstructured.RemoveNestedField(c.Object, path...)
	}
	if anns, found, _ := unstructured.NestedMap(c.Object, keyMetadata, "annotations"); found && len(anns) == 0 {
		unstructured.RemoveNestedField(c.Object, keyMetadata, "annotations")
	}
	raw, err := yaml.Marshal(c.Object)
	if err != nil {
		return ""
	}

	return scrubText(string(raw))
}

// diffObjects shows what a change does to an object. A nil live object is a
// creation. The result is empty if nothing changes.
func (r *Registry) diffObjects(live, after *unstructured.Unstructured) string {
	if after == nil {
		return ""
	}
	if live == nil {
		return "new object:\n" + r.preview(after)
	}
	text, err := difflib.GetUnifiedDiffString(difflib.UnifiedDiff{
		A:        difflib.SplitLines(r.preview(live)),
		B:        difflib.SplitLines(r.preview(after)),
		FromFile: "live",
		ToFile:   "after",
		Context:  3,
	})
	if err != nil {
		return ""
	}

	return strings.TrimRight(text, "\n")
}

// cutDetail shortens the detail of an approval at a line boundary.
func cutDetail(s string) string {
	if len(s) <= maxApprovalDetail {
		return s
	}
	cut := maxApprovalDetail
	if i := strings.LastIndexByte(s[:cut], '\n'); i > 0 {
		cut = i
	}

	return s[:cut] + "\n[detail cut]"
}

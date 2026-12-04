// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package drift

import (
	"fmt"
	"strings"

	"github.com/pmezard/go-difflib/difflib"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

const diffContext = 3

// Diff returns the unified diff of the normalised pod template of a workload
// between the first cluster of order that holds it, and each other cluster
// that holds it and differs. Each diff is headed by the names of the clusters.
// Clusters that do not hold the workload are listed as such. It is blank if
// every cluster that holds the workload agrees.
//
// names maps a cluster to the name to show for it, which is the cluster itself
// if absent.
func Diff(order []string, names map[string]string, objs map[string]*unstructured.Unstructured) string {
	texts := make(map[string]string, len(objs))
	for c, o := range objs {
		if o != nil {
			texts[c] = TemplateYAML(o)
		}
	}

	return DiffTexts(order, names, texts)
}

// DiffTexts is Diff for text: the first cluster of order that has a text is
// the one the others are compared with, and the clusters that have none are
// listed as not holding it.
func DiffTexts(order []string, names, texts map[string]string) string {
	label := func(c string) string {
		if n := names[c]; n != "" {
			return n
		}

		return c
	}

	var (
		base     string
		baseText string
		out      strings.Builder
		missing  []string
	)
	for _, c := range order {
		text, ok := texts[c]
		if !ok {
			missing = append(missing, label(c))
			continue
		}
		if base == "" {
			base, baseText = c, text
			continue
		}
		if text == baseText {
			continue
		}
		d, err := difflib.GetUnifiedDiffString(difflib.UnifiedDiff{
			A:        difflib.SplitLines(baseText),
			B:        difflib.SplitLines(text),
			FromFile: label(base),
			ToFile:   label(c),
			Context:  diffContext,
		})
		if err != nil {
			fmt.Fprintf(&out, "--- %s\n+++ %s\n(unable to diff: %v)\n", label(base), label(c), err)
			continue
		}
		out.WriteString(d)
	}
	if len(missing) > 0 {
		fmt.Fprintf(&out, "\nNot present in: %s\n", strings.Join(missing, ", "))
	}

	return out.String()
}

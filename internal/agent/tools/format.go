// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"text/tabwriter"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/yaml"
)

// capText cuts text to at most max bytes at a line boundary and says so.
func capText(text string, maxBytes int) (out string, cut bool) {
	if len(text) <= maxBytes {
		return text, false
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(text[end]) {
		end--
	}
	if i := strings.LastIndexByte(text[:end], '\n'); i > 0 {
		end = i
	}

	return fmt.Sprintf("%s\n[truncated: showing %d of %d bytes — narrow with namespace, labelSelector or limit]", text[:end], end, len(text)), true
}

// grid renders rows as aligned columns.
func grid(header []string, rows [][]string) string {
	var buf bytes.Buffer
	w := tabwriter.NewWriter(&buf, 0, 8, 2, ' ', 0)
	_, _ = fmt.Fprintln(w, strings.Join(header, "\t"))
	for _, row := range rows {
		_, _ = fmt.Fprintln(w, strings.Join(row, "\t"))
	}
	_ = w.Flush()

	return strings.TrimRight(buf.String(), "\n")
}

// encode encodes an object as YAML or JSON.
func encode(o *unstructured.Unstructured, format string) (string, error) {
	if format == "json" {
		raw, err := json.MarshalIndent(o.Object, "", "  ")

		return string(raw), err
	}
	raw, err := yaml.Marshal(o.Object)

	return strings.TrimRight(string(raw), "\n"), err
}

// cell formats a table cell.
func cell(v any) string {
	switch t := v.(type) {
	case nil:
		return ""
	case string:
		return strings.ReplaceAll(t, "\n", " ")
	default:
		return fmt.Sprint(t)
	}
}

func plural(n int, word string) string {
	if n == 1 {
		return fmt.Sprintf("1 %s", word)
	}

	return fmt.Sprintf("%d %ss", n, word)
}

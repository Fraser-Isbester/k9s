// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/xeipuuv/gojsonschema"
)

const (
	keyType        = "type"
	keyDescription = "description"
	typeString     = "string"
)

// props maps argument names to their schemas.
type props map[string]map[string]any

func objectSchema(required []string, p props) json.RawMessage {
	s := map[string]any{keyType: "object", "additionalProperties": false, "properties": p}
	if len(required) > 0 {
		s["required"] = required
	}
	raw, err := json.Marshal(s)
	if err != nil {
		panic("tools: bad schema: " + err.Error())
	}

	return raw
}

func sStr(desc string) map[string]any {
	return map[string]any{keyType: typeString, keyDescription: desc}
}

func sBool(desc string) map[string]any {
	return map[string]any{keyType: "boolean", keyDescription: desc}
}

func sInt(desc string, lo, hi int) map[string]any {
	m := map[string]any{keyType: "integer", keyDescription: desc, "minimum": lo}
	if hi > 0 {
		m["maximum"] = hi
	}

	return m
}

func sEnum(desc string, vals ...string) map[string]any {
	return map[string]any{keyType: typeString, keyDescription: desc, "enum": vals}
}

func sStrs(desc string, minItems int) map[string]any {
	m := map[string]any{keyType: "array", keyDescription: desc, "items": map[string]any{keyType: typeString}}
	if minItems > 0 {
		m["minItems"] = minItems
	}

	return m
}

func sEnums(desc string, vals ...string) map[string]any {
	return map[string]any{keyType: "array", keyDescription: desc, "items": map[string]any{keyType: typeString, "enum": vals}}
}

func sStrMap(desc string) map[string]any {
	return map[string]any{keyType: "object", keyDescription: desc, "additionalProperties": map[string]any{keyType: typeString}}
}

var clusterProp = sStr("Kube context name, exactly as list_clusters returns it. Required: there is no default cluster.")

// validate checks raw arguments against a compiled schema and says what is wrong.
func validate(s *gojsonschema.Schema, raw []byte) error {
	if t := strings.TrimSpace(string(raw)); t == "" || t == "null" {
		raw = []byte("{}")
	}
	var probe any
	if err := json.Unmarshal(raw, &probe); err != nil {
		return fmt.Errorf("arguments are not valid JSON: %w", err)
	}
	if _, ok := probe.(map[string]any); !ok {
		return errors.New("arguments must be a JSON object")
	}
	res, err := s.Validate(gojsonschema.NewBytesLoader(raw))
	if err != nil {
		return fmt.Errorf("validating arguments: %w", err)
	}
	if res.Valid() {
		return nil
	}
	msgs := make([]string, 0, len(res.Errors()))
	for _, e := range res.Errors() {
		msgs = append(msgs, e.String())
	}

	return fmt.Errorf("invalid arguments: %s", strings.Join(msgs, "; "))
}

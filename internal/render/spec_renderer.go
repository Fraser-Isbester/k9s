// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package render

import (
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/model1"
	"github.com/derailed/tview"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// ColumnExtractor extracts a single display cell from an Unstructured object.
type ColumnExtractor func(raw *unstructured.Unstructured) string

// FieldSpec pairs a table header column with its defensive field extractor.
type FieldSpec struct {
	Header  model1.HeaderColumn
	Extract ColumnExtractor
}

// ResourceSpec describes a declarative, Unstructured-backed resource renderer.
type ResourceSpec struct {
	Name          string
	ClusterScoped bool
	Columns       []FieldSpec
	header        model1.Header
}

// Header returns the prebuilt model1.Header for this spec.
func (s ResourceSpec) Header() model1.Header {
	if len(s.header) == len(s.Columns) {
		return s.header
	}
	h := make(model1.Header, len(s.Columns))
	for i, c := range s.Columns {
		h[i] = c.Header
	}
	return h
}

// SpecRenderer is a generic, panic-safe, Unstructured-backed renderer driven by a ResourceSpec.
type SpecRenderer struct {
	Base
	spec ResourceSpec
}

// NewSpecRenderer constructs a fresh SpecRenderer for the given ResourceSpec.
func NewSpecRenderer(spec ResourceSpec) *SpecRenderer {
	spec.header = spec.Header()
	return &SpecRenderer{spec: spec}
}

// NewSpecRendererFunc returns a model1.Renderer constructor for a named registered spec.
// Panics at startup if name is not registered in registeredSpecs.
func NewSpecRendererFunc(name string) func() model1.Renderer {
	spec, ok := registeredSpecs[name]
	if !ok {
		panic(fmt.Sprintf("unknown render spec %q", name))
	}
	spec.header = spec.Header()
	return func() model1.Renderer {
		return &SpecRenderer{spec: spec}
	}
}

// Header returns a header row.
func (s *SpecRenderer) Header(_ string) model1.Header {
	return s.doHeader(s.spec.Header())
}

// Render renders a K8s Unstructured resource to screen with nil-safety and panic recovery.
func (s *SpecRenderer) Render(o any, _ string, row *model1.Row) (retErr error) {
	if row == nil {
		return errors.New("row is nil")
	}
	raw, ok := o.(*unstructured.Unstructured)
	if !ok || raw == nil {
		return fmt.Errorf("expected *Unstructured, but got %T", o)
	}

	defer func() {
		if r := recover(); r != nil {
			retErr = fmt.Errorf("render %s panic: %v", s.spec.Name, r)
		}
	}()

	if raw.Object == nil {
		raw = &unstructured.Unstructured{Object: map[string]any{}}
	}

	hdr := s.spec.Header()
	ns := raw.GetNamespace()
	name := raw.GetName()
	if s.spec.ClusterScoped {
		row.ID = client.FQN(client.ClusterScope, name)
	} else {
		row.ID = client.FQN(ns, name)
	}

	fields := make(model1.Fields, len(s.spec.Columns))
	for i, col := range s.spec.Columns {
		if col.Extract == nil {
			fields[i] = NAValue
			continue
		}
		fields[i] = col.Extract(raw)
	}
	row.Fields = fields
	stashAge(row, raw.GetCreationTimestamp())

	if s.specs.isEmpty() {
		return nil
	}
	cols, err := s.specs.realize(raw, hdr, row)
	cols.hydrateRow(row)

	return err
}

// ValidateSpecs verifies invariants across all registered ResourceSpecs.
func ValidateSpecs() error {
	if len(registeredSpecs) == 0 {
		return errors.New("no resource specs registered")
	}
	for key, spec := range registeredSpecs {
		if spec.Name == "" {
			return fmt.Errorf("spec %q has empty Name", key)
		}
		if len(spec.Columns) == 0 {
			return fmt.Errorf("spec %q has no columns", key)
		}
		hdr := spec.Header()
		if len(hdr) != len(spec.Columns) {
			return fmt.Errorf("spec %q header/column length mismatch: %d != %d", key, len(hdr), len(spec.Columns))
		}
		for i, col := range spec.Columns {
			if col.Header.Name == "" {
				return fmt.Errorf("spec %q column %d has empty header name", key, i)
			}
			if col.Extract == nil {
				return fmt.Errorf("spec %q column %d (%s) has nil extractor", key, i, col.Header.Name)
			}
		}
		// Smoke-test against an empty Unstructured object.
		r := NewSpecRenderer(spec)
		var row model1.Row
		if err := r.Render(&unstructured.Unstructured{}, "", &row); err != nil {
			return fmt.Errorf("spec %q failed empty render: %w", key, err)
		}
		if len(row.Fields) != len(hdr) {
			return fmt.Errorf("spec %q empty render field count mismatch: got %d, want %d", key, len(row.Fields), len(hdr))
		}
	}
	return nil
}

// RegisteredSpecNames returns the names of all registered declarative specs.
func RegisteredSpecNames() []string {
	names := make([]string, 0, len(registeredSpecs))
	for k := range registeredSpecs {
		names = append(names, k)
	}
	return names
}

// ----------------------------------------------------------------------------
// Defensive Unstructured Field Extractors...

func extractNamespace(raw *unstructured.Unstructured) string {
	return raw.GetNamespace()
}

func extractName(raw *unstructured.Unstructured) string {
	return raw.GetName()
}

func extractLabels(raw *unstructured.Unstructured) string {
	return mapToStr(raw.GetLabels())
}

func extractEmpty(_ *unstructured.Unstructured) string {
	return ""
}

func extractAge(raw *unstructured.Unstructured) string {
	return ToAge(raw.GetCreationTimestamp())
}

func safeNestedField(raw *unstructured.Unstructured, fields ...string) (any, bool) {
	if raw == nil || raw.Object == nil {
		return nil, false
	}
	v, found, err := unstructured.NestedFieldNoCopy(raw.Object, fields...)
	if err != nil || !found || v == nil {
		return nil, false
	}
	return v, true
}

func safeNestedString(raw *unstructured.Unstructured, fallback string, fields ...string) string {
	v, ok := safeNestedField(raw, fields...)
	if !ok {
		return fallback
	}
	switch t := v.(type) {
	case string:
		return t
	default:
		return fallback
	}
}

func safeNestedInt64(raw *unstructured.Unstructured, fields ...string) (int64, bool) {
	v, ok := safeNestedField(raw, fields...)
	if !ok {
		return 0, false
	}
	switch t := v.(type) {
	case int64:
		return t, true
	case int32:
		return int64(t), true
	case int:
		return int64(t), true
	case float64:
		return int64(t), true
	default:
		return 0, false
	}
}

func safeNestedIntStr(raw *unstructured.Unstructured, fields ...string) string {
	v, ok := safeNestedInt64(raw, fields...)
	if !ok {
		return "0"
	}
	return strconv.FormatInt(v, 10)
}

func safeNestedIntOrString(raw *unstructured.Unstructured, fields ...string) string {
	v, ok := safeNestedField(raw, fields...)
	if !ok {
		return NAValue
	}
	switch t := v.(type) {
	case int64:
		return strconv.FormatInt(t, 10)
	case int32:
		return strconv.FormatInt(int64(t), 10)
	case int:
		return strconv.Itoa(t)
	case float64:
		return strconv.FormatInt(int64(t), 10)
	case string:
		return t
	default:
		return NAValue
	}
}

func safeNestedBoolStr(raw *unstructured.Unstructured, fields ...string) string {
	v, ok := safeNestedField(raw, fields...)
	if !ok {
		return falseStr
	}
	b, ok := v.(bool)
	if !ok {
		return falseStr
	}
	return strconv.FormatBool(b)
}

func safeNestedMapLen(raw *unstructured.Unstructured, fields ...string) string {
	v, ok := safeNestedField(raw, fields...)
	if !ok {
		return "0"
	}
	m, ok := v.(map[string]any)
	if !ok {
		return "0"
	}
	return strconv.Itoa(len(m))
}

func safeNestedSliceLen(raw *unstructured.Unstructured, fields ...string) string {
	v, ok := safeNestedField(raw, fields...)
	if !ok {
		return "0"
	}
	s, ok := v.([]any)
	if !ok {
		return "0"
	}
	return strconv.Itoa(len(s))
}

func safeNestedSlice(raw *unstructured.Unstructured, fields ...string) []any {
	v, ok := safeNestedField(raw, fields...)
	if !ok {
		return nil
	}
	s, ok := v.([]any)
	if !ok {
		return nil
	}
	return s
}

func safeMapString(m map[string]any, key string) string {
	if m == nil {
		return ""
	}
	s, _ := m[key].(string)
	return s
}

// ----------------------------------------------------------------------------
// Resource-specific defensive helpers...

func scNameWithDefault(raw *unstructured.Unstructured) string {
	name := raw.GetName()
	ann := raw.GetAnnotations()
	if ann["storageclass.kubernetes.io/is-default-class"] == trueStr ||
		ann["storageclass.beta.kubernetes.io/is-default-class"] == trueStr {
		return name + " (default)"
	}
	return name
}

func extractSubjects(raw *unstructured.Unstructured) (kind, subjects string) {
	items := safeNestedSlice(raw, "subjects")
	if len(items) == 0 {
		return NAValue, ""
	}
	tt := make([]string, 0, len(items))
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		kind = toSubjectAlias(safeMapString(m, "kind"))
		tt = append(tt, safeMapString(m, "name"))
	}
	if len(tt) == 0 {
		return NAValue, ""
	}
	return kind, strings.Join(tt, ",")
}

func toSubjectAlias(s string) string {
	switch s {
	case "":
		return ""
	case "User":
		return "User"
	case "Group":
		return "Group"
	case "ServiceAccount":
		return "SvcAcct"
	default:
		return strings.ToUpper(s)
	}
}

func pdbDiagnose(raw *unstructured.Unstructured) string {
	desired, _ := safeNestedInt64(raw, "status", "desiredHealthy")
	current, _ := safeNestedInt64(raw, "status", "currentHealthy")
	if desired > current {
		return AsStatus(fmt.Errorf("expected %d but got %d", desired, current))
	}
	return ""
}

func extractEndpointsSubsets(raw *unstructured.Unstructured) string {
	subsets := safeNestedSlice(raw, "subsets")
	if len(subsets) == 0 {
		return MissingValue
	}
	const maxPorts = 3
	aa := make([]string, 0, len(subsets))
	for _, item := range subsets {
		sub, ok := item.(map[string]any)
		if !ok {
			continue
		}
		var ports []string
		if rawPorts, hasPorts := sub["ports"].([]any); hasPorts {
			ports = make([]string, 0, len(rawPorts))
			for _, p := range rawPorts {
				pm, isMap := p.(map[string]any)
				if !isMap {
					continue
				}
				switch pv := pm["port"].(type) {
				case int64:
					ports = append(ports, strconv.FormatInt(pv, 10))
				case float64:
					ports = append(ports, strconv.FormatInt(int64(pv), 10))
				case int:
					ports = append(ports, strconv.Itoa(pv))
				}
			}
		}
		rawAddrs, ok := sub["addresses"].([]any)
		if !ok || len(rawAddrs) == 0 {
			continue
		}
		ips := make([]string, 0, len(rawAddrs))
		for _, a := range rawAddrs {
			am, ok := a.(map[string]any)
			if !ok {
				continue
			}
			ip := safeMapString(am, "ip")
			if ip == "" {
				continue
			}
			switch {
			case len(ports) == 0:
				ips = append(ips, ip)
			case len(ports) > maxPorts:
				ips = append(ips, ip+":"+strings.Join(ports[:maxPorts], ",")+"...")
			default:
				ips = append(ips, ip+":"+strings.Join(ports, ","))
			}
		}
		if len(ips) > 0 {
			aa = append(aa, strings.Join(ips, ","))
		}
	}
	return missing(strings.Join(aa, ","))
}

func extractEndpointSlicePorts(raw *unstructured.Unstructured) string {
	items := safeNestedSlice(raw, "ports")
	if len(items) == 0 {
		return UnsetValue
	}
	aa := make([]string, 0, len(items))
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		switch pv := m["port"].(type) {
		case int64:
			aa = append(aa, strconv.FormatInt(pv, 10))
		case float64:
			aa = append(aa, strconv.FormatInt(int64(pv), 10))
		case int:
			aa = append(aa, strconv.Itoa(pv))
		}
	}
	return strings.Join(aa, ",")
}

func extractEndpointSliceAddrs(raw *unstructured.Unstructured) string {
	items := safeNestedSlice(raw, "endpoints")
	if len(items) == 0 {
		return UnsetValue
	}
	aa := make([]string, 0, len(items))
	for _, item := range items {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		addrs, ok := m["addresses"].([]any)
		if !ok {
			continue
		}
		for _, a := range addrs {
			if s, ok := a.(string); ok {
				aa = append(aa, s)
			}
		}
	}
	return strings.Join(aa, ",")
}

// ----------------------------------------------------------------------------
// Registered Declarative Resource Specs...

var registeredSpecs = map[string]ResourceSpec{
	"cm": {
		Name: "ConfigMap",
		Columns: []FieldSpec{
			{Header: model1.HeaderColumn{Name: colNamespace}, Extract: extractNamespace},
			{Header: model1.HeaderColumn{Name: colName}, Extract: extractName},
			{Header: model1.HeaderColumn{Name: "DATA"}, Extract: func(r *unstructured.Unstructured) string { return safeNestedMapLen(r, "data") }},
			{Header: model1.HeaderColumn{Name: colValid, Attrs: model1.Attrs{Wide: true}}, Extract: extractEmpty},
			{Header: model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true}}, Extract: extractAge},
		},
	},
	"sa": {
		Name: "ServiceAccount",
		Columns: []FieldSpec{
			{Header: model1.HeaderColumn{Name: colNamespace}, Extract: extractNamespace},
			{Header: model1.HeaderColumn{Name: colName}, Extract: extractName},
			{Header: model1.HeaderColumn{Name: "SECRET"}, Extract: func(r *unstructured.Unstructured) string { return safeNestedSliceLen(r, "secrets") }},
			{Header: model1.HeaderColumn{Name: colLabels, Attrs: model1.Attrs{Wide: true}}, Extract: extractLabels},
			{Header: model1.HeaderColumn{Name: colValid, Attrs: model1.Attrs{Wide: true}}, Extract: extractEmpty},
			{Header: model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true}}, Extract: extractAge},
		},
	},
	"sc": {
		Name:          "StorageClass",
		ClusterScoped: true,
		Columns: []FieldSpec{
			{Header: model1.HeaderColumn{Name: colName}, Extract: scNameWithDefault},
			{Header: model1.HeaderColumn{Name: "PROVISIONER"}, Extract: func(r *unstructured.Unstructured) string { return safeNestedString(r, "", "provisioner") }},
			{Header: model1.HeaderColumn{Name: "RECLAIMPOLICY"}, Extract: func(r *unstructured.Unstructured) string { return safeNestedString(r, NAValue, "reclaimPolicy") }},
			{
				Header:  model1.HeaderColumn{Name: "VOLUMEBINDINGMODE"},
				Extract: func(r *unstructured.Unstructured) string { return safeNestedString(r, NAValue, "volumeBindingMode") },
			},
			{
				Header:  model1.HeaderColumn{Name: "ALLOWVOLUMEEXPANSION"},
				Extract: func(r *unstructured.Unstructured) string { return safeNestedBoolStr(r, "allowVolumeExpansion") },
			},
			{Header: model1.HeaderColumn{Name: colLabels, Attrs: model1.Attrs{Wide: true}}, Extract: extractLabels},
			{Header: model1.HeaderColumn{Name: colValid, Attrs: model1.Attrs{Wide: true}}, Extract: extractEmpty},
			{Header: model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true}}, Extract: extractAge},
		},
	},
	"cr": {
		Name:          "ClusterRole",
		ClusterScoped: true,
		Columns: []FieldSpec{
			{Header: model1.HeaderColumn{Name: colName}, Extract: extractName},
			{Header: model1.HeaderColumn{Name: colLabels, Attrs: model1.Attrs{Wide: true}}, Extract: extractLabels},
			{Header: model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true}}, Extract: extractAge},
		},
	},
	"crb": {
		Name:          "ClusterRoleBinding",
		ClusterScoped: true,
		Columns: []FieldSpec{
			{Header: model1.HeaderColumn{Name: colName}, Extract: extractName},
			{Header: model1.HeaderColumn{Name: "CLUSTERROLE"}, Extract: func(r *unstructured.Unstructured) string { return safeNestedString(r, "", "roleRef", "name") }},
			{Header: model1.HeaderColumn{Name: "SUBJECT-KIND"}, Extract: func(r *unstructured.Unstructured) string { k, _ := extractSubjects(r); return k }},
			{Header: model1.HeaderColumn{Name: "SUBJECTS"}, Extract: func(r *unstructured.Unstructured) string { _, s := extractSubjects(r); return s }},
			{Header: model1.HeaderColumn{Name: colLabels, Attrs: model1.Attrs{Wide: true}}, Extract: extractLabels},
			{Header: model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true}}, Extract: extractAge},
		},
	},
	"ro": {
		Name: "Role",
		Columns: []FieldSpec{
			{Header: model1.HeaderColumn{Name: colNamespace}, Extract: extractNamespace},
			{Header: model1.HeaderColumn{Name: colName}, Extract: extractName},
			{Header: model1.HeaderColumn{Name: colLabels, Attrs: model1.Attrs{Wide: true}}, Extract: extractLabels},
			{Header: model1.HeaderColumn{Name: colValid, Attrs: model1.Attrs{Wide: true}}, Extract: extractEmpty},
			{Header: model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true}}, Extract: extractAge},
		},
	},
	"rob": {
		Name: "RoleBinding",
		Columns: []FieldSpec{
			{Header: model1.HeaderColumn{Name: colNamespace}, Extract: extractNamespace},
			{Header: model1.HeaderColumn{Name: colName}, Extract: extractName},
			{Header: model1.HeaderColumn{Name: "ROLE"}, Extract: func(r *unstructured.Unstructured) string { return safeNestedString(r, "", "roleRef", "name") }},
			{Header: model1.HeaderColumn{Name: colKind}, Extract: func(r *unstructured.Unstructured) string { k, _ := extractSubjects(r); return k }},
			{Header: model1.HeaderColumn{Name: "SUBJECTS"}, Extract: func(r *unstructured.Unstructured) string { _, s := extractSubjects(r); return s }},
			{Header: model1.HeaderColumn{Name: colLabels, Attrs: model1.Attrs{Wide: true}}, Extract: extractLabels},
			{Header: model1.HeaderColumn{Name: colValid, Attrs: model1.Attrs{Wide: true}}, Extract: extractEmpty},
			{Header: model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true}}, Extract: extractAge},
		},
	},
	"pdb": {
		Name: "PodDisruptionBudget",
		Columns: []FieldSpec{
			{Header: model1.HeaderColumn{Name: colNamespace}, Extract: extractNamespace},
			{Header: model1.HeaderColumn{Name: colName}, Extract: extractName},
			{
				Header:  model1.HeaderColumn{Name: "MIN-AVAILABLE", Attrs: model1.Attrs{Align: tview.AlignRight}},
				Extract: func(r *unstructured.Unstructured) string { return safeNestedIntOrString(r, "spec", "minAvailable") },
			},
			{
				Header:  model1.HeaderColumn{Name: "MAX-UNAVAILABLE", Attrs: model1.Attrs{Align: tview.AlignRight}},
				Extract: func(r *unstructured.Unstructured) string { return safeNestedIntOrString(r, "spec", "maxUnavailable") },
			},
			{
				Header:  model1.HeaderColumn{Name: "ALLOWED-DISRUPTIONS", Attrs: model1.Attrs{Align: tview.AlignRight}},
				Extract: func(r *unstructured.Unstructured) string { return safeNestedIntStr(r, "status", "disruptionsAllowed") },
			},
			{
				Header:  model1.HeaderColumn{Name: colCurrent, Attrs: model1.Attrs{Align: tview.AlignRight}},
				Extract: func(r *unstructured.Unstructured) string { return safeNestedIntStr(r, "status", "currentHealthy") },
			},
			{
				Header:  model1.HeaderColumn{Name: colDesired, Attrs: model1.Attrs{Align: tview.AlignRight}},
				Extract: func(r *unstructured.Unstructured) string { return safeNestedIntStr(r, "status", "desiredHealthy") },
			},
			{
				Header:  model1.HeaderColumn{Name: "EXPECTED", Attrs: model1.Attrs{Align: tview.AlignRight}},
				Extract: func(r *unstructured.Unstructured) string { return safeNestedIntStr(r, "status", "expectedPods") },
			},
			{Header: model1.HeaderColumn{Name: colLabels, Attrs: model1.Attrs{Wide: true}}, Extract: extractLabels},
			{Header: model1.HeaderColumn{Name: colValid, Attrs: model1.Attrs{Wide: true}}, Extract: pdbDiagnose},
			{Header: model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true}}, Extract: extractAge},
		},
	},
	"ep": {
		Name: "Endpoints",
		Columns: []FieldSpec{
			{Header: model1.HeaderColumn{Name: colNamespace}, Extract: extractNamespace},
			{Header: model1.HeaderColumn{Name: colName}, Extract: extractName},
			{Header: model1.HeaderColumn{Name: "ENDPOINTS"}, Extract: extractEndpointsSubsets},
			{Header: model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true}}, Extract: extractAge},
		},
	},
	"eps": {
		Name: "EndpointSlice",
		Columns: []FieldSpec{
			{Header: model1.HeaderColumn{Name: colNamespace}, Extract: extractNamespace},
			{Header: model1.HeaderColumn{Name: colName}, Extract: extractName},
			{Header: model1.HeaderColumn{Name: "ADDRESSTYPE"}, Extract: func(r *unstructured.Unstructured) string { return safeNestedString(r, "", "addressType") }},
			{Header: model1.HeaderColumn{Name: colPorts}, Extract: extractEndpointSlicePorts},
			{Header: model1.HeaderColumn{Name: "ENDPOINTS"}, Extract: extractEndpointSliceAddrs},
			{Header: model1.HeaderColumn{Name: colAge, Attrs: model1.Attrs{Time: true}}, Extract: extractAge},
		},
	},
}

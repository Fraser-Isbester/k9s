// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package prom

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"time"
)

// Sample is one element of an instant vector.
type Sample struct {
	Labels map[string]string
	Value  float64
	// At is the evaluation time of the instant query.
	At time.Time
}

// Vector is the result of an instant query.
type Vector []Sample

// Point is one timestamped value in a range series.
type Point struct {
	Value float64
	At    time.Time
}

// Series is one time series in a range query matrix.
type Series struct {
	Labels map[string]string
	Points []Point
}

// Matrix is the result of a range query.
type Matrix []Series

// APIError is an error reported by Prometheus itself.
type APIError struct {
	// Status is the HTTP status, when known.
	Status int
	Type   string
	Msg    string
}

// Error implements error.
func (e *APIError) Error() string {
	if e.Type == "" {
		return "prometheus: " + e.Msg
	}

	return fmt.Sprintf("prometheus: %s: %s", e.Type, e.Msg)
}

type envelope struct {
	Status    string   `json:"status"`
	ErrorType string   `json:"errorType"`
	Error     string   `json:"error"`
	Warnings  []string `json:"warnings"`
	Data      struct {
		ResultType string          `json:"resultType"`
		Result     json.RawMessage `json:"result"`
	} `json:"data"`
}

type vectorItem struct {
	Metric map[string]string `json:"metric"`
	Value  *[2]any           `json:"value"`
}

type matrixItem struct {
	Metric map[string]string `json:"metric"`
	Values [][2]any          `json:"values"`
}

// Parse decodes /api/v1/query. vector and scalar are accepted; matrix/string are
// errors; NaN/±Inf samples are dropped (never rendered as numbers).
func Parse(body []byte) (Vector, []string, error) {
	var env envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, nil, fmt.Errorf("prometheus: unexpected response: %w", err)
	}
	switch env.Status {
	case "success":
	case "error":
		return nil, env.Warnings, &APIError{Type: env.ErrorType, Msg: env.Error}
	default:
		return nil, nil, fmt.Errorf("prometheus: unexpected response status %q", env.Status)
	}

	switch env.Data.ResultType {
	case "vector":
		var items []vectorItem
		if err := json.Unmarshal(env.Data.Result, &items); err != nil {
			return nil, nil, fmt.Errorf("prometheus: invalid vector: %w", err)
		}
		vv := make(Vector, 0, len(items))
		for i := range items {
			// Native histograms carry no plain value.
			if items[i].Value == nil {
				continue
			}
			s, ok, err := sample(items[i].Value)
			if err != nil {
				return nil, nil, err
			}
			if ok {
				s.Labels = items[i].Metric
				vv = append(vv, s)
			}
		}
		return vv, env.Warnings, nil
	case "scalar":
		var pair [2]any
		if err := json.Unmarshal(env.Data.Result, &pair); err != nil {
			return nil, nil, fmt.Errorf("prometheus: invalid scalar: %w", err)
		}
		s, ok, err := sample(&pair)
		if err != nil {
			return nil, nil, err
		}
		if !ok {
			return Vector{}, env.Warnings, nil
		}
		return Vector{s}, env.Warnings, nil
	default:
		return nil, nil, fmt.Errorf("prometheus: unsupported result type %q", env.Data.ResultType)
	}
}

// ParseMatrix decodes /api/v1/query_range. Only matrix results are accepted;
// NaN/±Inf points are dropped.
func ParseMatrix(body []byte) (Matrix, []string, error) {
	var env envelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, nil, fmt.Errorf("prometheus: unexpected response: %w", err)
	}
	switch env.Status {
	case "success":
	case "error":
		return nil, env.Warnings, &APIError{Type: env.ErrorType, Msg: env.Error}
	default:
		return nil, nil, fmt.Errorf("prometheus: unexpected response status %q", env.Status)
	}

	if env.Data.ResultType != "matrix" {
		return nil, nil, fmt.Errorf("prometheus: unsupported result type %q", env.Data.ResultType)
	}

	var items []matrixItem
	if err := json.Unmarshal(env.Data.Result, &items); err != nil {
		return nil, nil, fmt.Errorf("prometheus: invalid matrix: %w", err)
	}
	mm := make(Matrix, 0, len(items))
	for i := range items {
		pts := make([]Point, 0, len(items[i].Values))
		for j := range items[i].Values {
			s, ok, err := sample(&items[i].Values[j])
			if err != nil {
				return nil, nil, err
			}
			if ok {
				pts = append(pts, Point{Value: s.Value, At: s.At})
			}
		}
		mm = append(mm, Series{Labels: items[i].Metric, Points: pts})
	}

	return mm, env.Warnings, nil
}

// sample decodes a [timestamp, "value"] pair. ok is false for non finite values.
func sample(p *[2]any) (s Sample, ok bool, err error) {
	ts, isNum := p[0].(float64)
	str, isStr := p[1].(string)
	if !isNum || !isStr {
		return s, false, errors.New("prometheus: invalid sample")
	}
	v, err := strconv.ParseFloat(str, 64)
	if err != nil {
		return s, false, fmt.Errorf("prometheus: invalid sample value %q", str)
	}
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return s, false, nil
	}

	// Prometheus timestamps have a millisecond resolution.
	return Sample{Value: v, At: time.UnixMilli(int64(math.Round(ts * 1000)))}, true, nil
}

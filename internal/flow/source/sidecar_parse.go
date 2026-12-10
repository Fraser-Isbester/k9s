// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package source

import (
	"bufio"
	"errors"
	"io"
	"math"
	"sort"
	"strconv"
	"strings"
)

// maxLine bounds one line of the text: a longer one is not a metric line of the
// mesh.
const maxLine = 1 << 20

// errMalformed is a line of the text that does not read as a sample.
var errMalformed = errors.New("malformed metrics line")

// parseText reads the Prometheus text format from r, line by line, and calls
// emit for the samples whose name want accepts. Nothing else is parsed: the
// labels map passed to emit is reused for the next line, so emit must not keep
// it. Lines that are comments or blank are skipped, and a line that is not a
// sample of a wanted family is skipped without being read. A wanted line that
// is malformed ends the read with an error: what is not understood is not
// guessed.
func parseText(r io.Reader, want func(name string) bool, emit func(name string, labels map[string]string, value float64)) error {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), maxLine)
	labels := make(map[string]string, 16)

	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		name, rest := splitName(line)
		if name == "" || !want(name) {
			continue
		}
		clear(labels)
		rest, err := parseLabels(rest, labels)
		if err != nil {
			return err
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 || len(fields) > 2 {
			return errMalformed
		}
		v, err := strconv.ParseFloat(fields[0], 64)
		// A counter is a number: one that is not would make every figure
		// worked out of it one neither.
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return errMalformed
		}
		emit(name, labels, v)
	}

	return sc.Err()
}

// splitName cuts the name of the metric off the line.
func splitName(line string) (name, rest string) {
	i := strings.IndexAny(line, "{ \t")
	if i < 0 {
		return line, ""
	}

	return line[:i], line[i:]
}

// parseLabels reads the optional {k="v",...} that opens s and returns what
// follows it.
func parseLabels(s string, into map[string]string) (string, error) {
	s = strings.TrimLeft(s, " \t")
	if s == "" || s[0] != '{' {
		return s, nil
	}
	s = s[1:]
	for {
		s = strings.TrimLeft(s, " \t,")
		if s == "" {
			return "", errMalformed
		}
		if s[0] == '}' {
			return s[1:], nil
		}
		eq := strings.IndexByte(s, '=')
		if eq <= 0 || len(s) < eq+2 || s[eq+1] != '"' {
			return "", errMalformed
		}
		key := strings.TrimSpace(s[:eq])
		val, rest, ok := unquote(s[eq+2:])
		if !ok {
			return "", errMalformed
		}
		into[key], s = val, rest
	}
}

// unquote reads a label value up to its closing quote, with the escapes of the
// format, and returns what follows.
func unquote(s string) (val, rest string, ok bool) {
	i := strings.IndexAny(s, `"\`)
	if i < 0 {
		return "", "", false
	}
	if s[i] == '"' {
		return s[:i], s[i+1:], true
	}

	var b strings.Builder
	for i = 0; i < len(s); i++ {
		switch c := s[i]; c {
		case '"':
			return b.String(), s[i+1:], true
		case '\\':
			i++
			if i >= len(s) {
				return "", "", false
			}
			switch s[i] {
			case 'n':
				b.WriteByte('\n')
			default:
				b.WriteByte(s[i])
			}
		default:
			b.WriteByte(c)
		}
	}

	return "", "", false
}

// bucket is one cumulative bucket of a histogram: the count of observations
// at or under Le.
type bucket struct {
	Le, Count float64
}

// quantile is histogram_quantile: the value under which the fraction q of the
// observations fall, by linear interpolation inside the bucket that holds it.
// The buckets are cumulative and need not be sorted. It reports false when
// there is nothing to say: no observations, or not a histogram.
func quantile(q float64, buckets map[float64]float64) (float64, bool) {
	if q < 0 || q > 1 || len(buckets) < 2 {
		return 0, false
	}
	bb := make([]bucket, 0, len(buckets))
	for le, c := range buckets {
		bb = append(bb, bucket{le, c})
	}
	sort.Slice(bb, func(i, j int) bool { return bb[i].Le < bb[j].Le })
	if !math.IsInf(bb[len(bb)-1].Le, +1) {
		return 0, false
	}
	// Buckets that are cumulative never go down; one that does is made to
	// follow the one before it, as the quantile of a torn read.
	for i := 1; i < len(bb); i++ {
		bb[i].Count = math.Max(bb[i].Count, bb[i-1].Count)
	}

	total := bb[len(bb)-1].Count
	if !(total > 0) || math.IsInf(total, 0) {
		return 0, false
	}
	rank := q * total
	i := sort.Search(len(bb), func(i int) bool { return bb[i].Count >= rank })
	switch {
	case i >= len(bb):
		return 0, false
	case i == len(bb)-1:
		// In the last bucket, which has no upper bound: the best that is known
		// is the highest bound that is.
		return bb[len(bb)-2].Le, true
	case i == 0 && bb[0].Le <= 0:
		return bb[0].Le, true
	}

	lower, before := 0.0, 0.0
	if i > 0 {
		lower, before = bb[i-1].Le, bb[i-1].Count
	}
	in := bb[i].Count - before
	if in <= 0 {
		return bb[i].Le, true
	}

	return lower + (bb[i].Le-lower)*(rank-before)/in, true
}

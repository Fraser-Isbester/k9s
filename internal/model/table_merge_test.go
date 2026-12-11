// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package model

import (
	"fmt"
	"math/rand"
	"testing"

	"github.com/derailed/k9s/internal/model1"
	"github.com/stretchr/testify/assert"
)

var colPool = []string{"NAMESPACE", "NAME", "READY", "STATUS", "RESTARTS", "NODE", "IP", "CLUSTER", "LABELS"}

// randPart returns a part with a random header, AGE last, and random rows.
func randPart(rnd *rand.Rand, name string) clusterPart {
	hdr := model1.Header{}
	for _, c := range colPool {
		if c == "NAME" || rnd.Intn(3) > 0 {
			hdr = append(hdr, model1.HeaderColumn{Name: c})
		}
	}
	hdr = append(hdr, model1.HeaderColumn{Name: "AGE"})

	return clusterPart{name: name, header: hdr, rows: randRows(rnd, len(hdr), 1+rnd.Intn(8))}
}

func randRows(rnd *rand.Rand, width, n int) model1.Rows {
	rows := make(model1.Rows, n)
	for i := range rows {
		ff := make(model1.Fields, width)
		for j := range ff {
			ff[j] = fmt.Sprintf("v%d", rnd.Intn(5))
		}
		rows[i] = model1.Row{ID: fmt.Sprintf("default/p%d", i), Fields: ff}
	}

	return rows
}

// TestMergeIncrementalEqualsFull merges parts that change a little at a time,
// and checks the incremental merge against a full one after every step.
func TestMergeIncrementalEqualsFull(t *testing.T) {
	for seed := range int64(30) {
		rnd := rand.New(rand.NewSource(seed)) //nolint:gosec // reproducible test data.
		in := make([]mergeIn, 2+rnd.Intn(5))
		for i := range in {
			in[i] = mergeIn{clusterPart: randPart(rnd, fmt.Sprintf("c%d", i)), ver: 1, hver: 1}
		}
		var m merger
		pos := rnd.Intn(4)
		for step := range 40 {
			switch op := rnd.Intn(6); op {
			case 0:
				// A cluster's rows change.
				p := &in[rnd.Intn(len(in))]
				p.rows = randRows(rnd, len(p.header), 1+rnd.Intn(8))
				p.ver++
			case 1:
				// A cluster gets another header.
				i := rnd.Intn(len(in))
				in[i].clusterPart = randPart(rnd, in[i].name)
				in[i].ver++
				in[i].hver++
			case 2:
				// A cluster leaves.
				if len(in) > 1 {
					i := rnd.Intn(len(in))
					in = append(in[:i:i], in[i+1:]...)
				}
			case 3:
				// A cluster joins.
				in = append(in, mergeIn{clusterPart: randPart(rnd, fmt.Sprintf("n%d", step)), ver: 1, hver: 1})
			case 4:
				pos = rnd.Intn(5)
			}

			parts := make([]clusterPart, len(in))
			for i := range in {
				parts[i] = in[i].clusterPart
			}
			wantH, wantR := mergeClusters(parts, pos)
			gotH, gotR := m.merge(in, pos)
			assert.Equal(t, wantH, gotH, "seed %d step %d header", seed, step)
			assert.Equal(t, wantR, gotR, "seed %d step %d rows", seed, step)
		}
	}
}

// A part whose rows did not change is not qualified again.
func TestMergeKeepsUnchangedPartsRows(t *testing.T) {
	rnd := rand.New(rand.NewSource(1)) //nolint:gosec // reproducible test data.
	in := []mergeIn{
		{clusterPart: randPart(rnd, "a"), ver: 1, hver: 1},
		{clusterPart: randPart(rnd, "b"), ver: 1, hver: 1},
	}
	in[1].header = in[0].header
	in[1].rows = randRows(rnd, len(in[0].header), 4)

	var m merger
	_, r1 := m.merge(in, 0)
	in[0].rows = randRows(rnd, len(in[0].header), 3)
	in[0].ver++
	_, r2 := m.merge(in, 0)

	na := len(in[0].rows)
	assert.Equal(t, r1[len(r1)-4:], r2[na:])
	assert.Same(t, &r1[len(r1)-1].Fields[0], &r2[len(r2)-1].Fields[0], "b is not qualified again")
}

func mergeClusters(parts []clusterPart, clusterPos int) (model1.Header, model1.Rows) {
	hdr, dst, pos := mergeHeaders(parts, clusterPos)

	var total int
	for _, p := range parts {
		total += len(p.rows)
	}
	rows := make(model1.Rows, 0, total)
	for k, p := range parts {
		rows = append(rows, qualify(p, dst[k], pos, len(hdr))...)
	}

	return hdr, rows
}

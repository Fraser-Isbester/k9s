// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui

import "github.com/derailed/k9s/internal/render"

// SetCountFn has the title show something else than the number of rows. It is
// for views whose rows are not what is worth counting.
func (t *Table) SetCountFn(fn func(rows int64) string) {
	t.mx.Lock()
	defer t.mx.Unlock()

	t.countFn = fn
}

// countText is what the title shows between brackets.
func (t *Table) countText(rows int64) string {
	t.mx.RLock()
	fn := t.countFn
	t.mx.RUnlock()
	if fn != nil {
		return fn(rows)
	}

	return render.AsThousands(rows)
}

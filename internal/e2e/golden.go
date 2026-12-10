// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// UpdateGolden makes Golden rewrite its files instead of comparing. The tests
// set it from their -update flag.
var UpdateGolden bool

// mask rewrites what changes from run to run. A rewrite keeps the width of the
// text it replaces together with the blanks after it, so the columns that
// follow stay where they are.
type mask struct {
	re   *regexp.Regexp
	with string
}

var masks = []mask{
	// Ages: 5s, 3m20s, 2h, 4d6h.
	{regexp.MustCompile(`\b\d+[smhdy](?:\d+[smhdy])*\b`), "~age"},
	// Versions: v0.51.0, v1.31.2-gke.100.
	{regexp.MustCompile(`\bv\d+\.\d+\.\d+[-+.\w]*`), "~ver"},
	// Replica set and pod suffixes: -5d8f7c9b4-x2k9p, -x2k9p.
	{regexp.MustCompile(`-[a-f0-9]{8,10}-[a-z0-9]{5}\b`), "-~rs"},
	// Temporary directories.
	{regexp.MustCompile(`/(?:var/folders|tmp|private)/[^\s│┌┐└┘─]+`), "/tmp/~"},
}

// Normalize makes a screen comparable across runs: ages, versions, random
// suffixes and temporary paths are replaced by fixed tokens that keep the
// columns aligned, the flash line and the signs of changed values are dropped, and so are
// trailing blanks.
func Normalize(screen string) string {
	lines := strings.Split(screen, "\n")
	for i, l := range lines {
		if isFlash(l) {
			lines[i] = ""
			continue
		}
		// The sign of a changed value goes after the next refresh.
		l = strings.ReplaceAll(l, "Δ", " ")
		for _, m := range masks {
			l = padMask(m, l)
		}
		lines[i] = strings.TrimRight(l, " ")
	}

	return strings.TrimRight(strings.Join(lines, "\n"), "\n") + "\n"
}

// flashFaces start the flash line, which comes and goes on its own time.
var flashFaces = []string{"😎", "😗", "😡"}

func isFlash(line string) bool {
	t := strings.TrimSpace(line)
	for _, f := range flashFaces {
		if strings.HasPrefix(t, f) {
			return true
		}
	}

	return false
}

// padMask replaces each match, and the blanks following it, by the token and
// as many blanks as are needed to keep the span's width.
func padMask(m mask, line string) string {
	idx := m.re.FindAllStringIndex(line, -1)
	if len(idx) == 0 {
		return line
	}
	var b strings.Builder
	last := 0
	for _, loc := range idx {
		start, end := loc[0], loc[1]
		for end < len(line) && line[end] == ' ' {
			end++
		}
		b.WriteString(line[last:start])
		span := len([]rune(line[start:end]))
		tok := m.with
		b.WriteString(tok)
		if pad := span - len([]rune(tok)); pad > 0 {
			b.WriteString(strings.Repeat(" ", pad))
		} else if end < len(line) {
			b.WriteString(" ")
		}
		last = end
	}
	b.WriteString(line[last:])

	return b.String()
}

func (h *Harness) normalize(screen string) string {
	screen = strings.ReplaceAll(screen, h.Dir, "/tmp/~")
	for _, d := range []string{filepath.Dir(h.Lab.Kubeconfig)} {
		screen = strings.ReplaceAll(screen, d, "/tmp/~")
	}

	screen = Normalize(screen)
	if len(h.extra) == 0 {
		return screen
	}
	lines := strings.Split(screen, "\n")
	for i, l := range lines {
		for _, m := range h.extra {
			l = padMask(m, l)
		}
		lines[i] = strings.TrimRight(l, " ")
	}

	return strings.Join(lines, "\n")
}

// Mask makes goldens of this harness replace what matches re by with, keeping
// the columns that follow in place, as the masks of Normalize do. It is for the
// figures of a screen that are measured by the clock and so never the same twice.
func (h *Harness) Mask(re, with string) {
	h.extra = append(h.extra, mask{regexp.MustCompile(re), with})
}

// Golden compares the normalised screen with testdata/<name>.golden. It keeps
// polling until they match, as the screen may still be settling, and fails with
// a line diff on timeout. With -update it waits for the screen to be stable and
// rewrites the file.
func (h *Harness) Golden(name string, timeout ...time.Duration) {
	h.t.Helper()

	path := filepath.Join("testdata", name+".golden")
	if UpdateGolden {
		h.writeGolden(path)
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		h.t.Fatalf("e2e: unable to read golden file (run with -update to create it): %v", err)
	}
	want := string(raw)

	limit := limitOf(timeout)
	deadline := time.Now().Add(limit)
	var got string
	for {
		got = h.normalize(h.Screen())
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(pollEvery)
	}
	h.t.Fatalf("e2e: screen differs from %s after %s (-want +got):\n%s", path, limit, lineDiff(want, got))
}

// writeGolden waits until the screen stops changing and saves it.
func (h *Harness) writeGolden(path string) {
	h.t.Helper()

	var prev string
	stable := 0
	deadline := time.Now().Add(DefaultTimeout)
	for stable < 6 {
		cur := h.normalize(h.Screen())
		if cur == prev {
			stable++
		} else {
			prev, stable = cur, 0
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("e2e: the screen never settled, last:\n%s", cur)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		h.t.Fatalf("e2e: %v", err)
	}
	if err := os.WriteFile(path, []byte(prev), 0o600); err != nil {
		h.t.Fatalf("e2e: %v", err)
	}
	h.t.Logf("e2e: wrote %s", path)
}

func lineDiff(want, got string) string {
	w, g := strings.Split(want, "\n"), strings.Split(got, "\n")
	var b strings.Builder
	for i := range max(len(w), len(g)) {
		var wl, gl string
		if i < len(w) {
			wl = w[i]
		}
		if i < len(g) {
			gl = g[i]
		}
		if wl == gl {
			continue
		}
		fmt.Fprintf(&b, "line %d:\n-%s\n+%s\n", i+1, wl, gl)
	}

	return b.String()
}

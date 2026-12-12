// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

package e2e

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/derailed/k9s/internal/fakecluster"
)

const (
	// DefaultTimeout bounds every wait. Waits return as soon as their
	// condition holds, so it only matters when something is wrong.
	DefaultTimeout = 30 * time.Second

	pollEvery = 20 * time.Millisecond
	session   = "k9s"
)

// Options configures a harness.
type Options struct {
	// Clusters is the number of fake clusters, named alpha, bravo, ... It is
	// ignored if Specs is set. Defaults to 1.
	Clusters int
	Specs    []ClusterSpec

	// Args are passed to k9s after --kubeconfig. Use ContextList to name the
	// fake clusters, e.g. "--contexts", ContextList(3).
	Args []string

	// Cols and Rows size the terminal. Defaults to 200x50.
	Cols, Rows int

	// Config is the content of k9s' config.yaml. A minimal one that turns off
	// the network release check is used if empty.
	Config string

	// Plugins and Hotkeys are the content of plugins.yaml and hotkeys.yaml.
	Plugins, Hotkeys string

	// Files holds more files under the k9s config dir, by relative path. A
	// per-context config lives at clusters/<cluster>/<context>/config.yaml.
	Files map[string]string

	// Seed populates each cluster before k9s starts.
	Seed func(name string, c *fakecluster.Cluster)

	// Env adds environment variables for k9s.
	Env map[string]string
}

const defaultConfig = `k9s:
  skipLatestRevCheck: true
  refreshRate: 1
`

// Harness is a running k9s in a terminal, with its fake clusters.
type Harness struct {
	Lab *Lab

	// Dir is the private directory holding the home, the k9s configuration and
	// the log of this run.
	Dir string

	t       testing.TB
	extra   []mask
	sock    string
	cols    int
	rows    int
	stopped atomic.Bool
}

var (
	seq atomic.Int64

	buildOnce sync.Once
	buildDir  string
	binary    string
	buildErr  error
)

// ContextList returns the comma separated context names of an n cluster lab.
func ContextList(n int) string {
	names := make([]string, n)
	for i, s := range SpecsFor(n) {
		names[i] = s.Name
	}

	return strings.Join(names, ",")
}

// Main runs the tests of a package and removes what the harness left behind.
// Call it from TestMain.
func Main(m *testing.M) int {
	code := m.Run()
	if buildDir != "" {
		_ = os.RemoveAll(buildDir)
	}

	return code
}

// k9sBinary builds k9s once per process unless E2E_K9S_BIN points at one.
func k9sBinary(t testing.TB) string {
	t.Helper()

	buildOnce.Do(func() {
		if p := os.Getenv("E2E_K9S_BIN"); p != "" {
			binary = p
			return
		}
		_, file, _, _ := runtime.Caller(0)
		root := filepath.Join(filepath.Dir(file), "..", "..")
		buildDir, buildErr = os.MkdirTemp("", "k9s-e2e-bin-")
		if buildErr != nil {
			return
		}
		binary = filepath.Join(buildDir, "k9s")
		cmd := exec.CommandContext(context.Background(), "go", "build", "-o", binary, ".")
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
		if out, err := cmd.CombinedOutput(); err != nil {
			buildErr = fmt.Errorf("unable to build k9s: %w\n%s", err, out)
		}
	})
	if buildErr != nil {
		t.Fatalf("e2e: %v", buildErr)
	}

	return binary
}

// Start launches k9s against fake clusters. The harness is stopped, and its
// exit checked, when the test completes.
func Start(t testing.TB, opts Options) *Harness { //nolint:gocritic // options are a value type by design.
	t.Helper()

	if _, err := exec.LookPath("tmux"); err != nil {
		t.Skip("e2e: tmux is not installed, install it to run the end-to-end tests")
	}
	bin := k9sBinary(t)

	specs := opts.Specs
	if len(specs) == 0 {
		specs = SpecsFor(max(opts.Clusters, 1))
	}
	lab := NewLab(t, specs)
	if opts.Seed != nil {
		lab.Each(opts.Seed)
	}

	h := &Harness{Lab: lab, t: t, cols: opts.Cols, rows: opts.Rows}
	if h.cols == 0 {
		h.cols = 200
	}
	if h.rows == 0 {
		h.rows = 50
	}
	h.Dir = h.writeFiles(opts)
	h.sock = fmt.Sprintf("k9s-e2e-%d-%d", os.Getpid(), seq.Add(1))
	t.Cleanup(h.Stop)

	h.tmuxConf()
	args := []string{
		"new-session", "-d", "-s", session, "-x", strconv.Itoa(h.cols), "-y", strconv.Itoa(h.rows),
		// The wrapper records the exit status itself: relying on tmux to notice
		// the exit of its child proved intermittent.
		"--", "sh", "-c", `status=$1; shift; env "$@"; echo $? > "$status"`, "sh", filepath.Join(h.Dir, "status"),
	}
	args = append(args, h.env(opts.Env)...)
	args = append(args, bin, "--kubeconfig", lab.Kubeconfig, "--splashless")
	args = append(args, opts.Args...)
	if out, err := h.tmux(args...); err != nil {
		t.Fatalf("e2e: unable to start tmux: %v\n%s", err, out)
	}

	return h
}

func (h *Harness) env(extra map[string]string) []string {
	cfg := filepath.Join(h.Dir, "config")
	env := map[string]string{
		"HOME":            filepath.Join(h.Dir, "home"),
		"XDG_CONFIG_HOME": filepath.Join(h.Dir, "xdg", "config"),
		"XDG_DATA_HOME":   filepath.Join(h.Dir, "xdg", "data"),
		"XDG_STATE_HOME":  filepath.Join(h.Dir, "xdg", "state"),
		"K9S_CONFIG_DIR":  cfg,
		"K9S_LOGS_DIR":    filepath.Join(h.Dir, "logs"),
		"KUBECACHEDIR":    filepath.Join(h.Dir, "kubecache"),
		"TERM":            "xterm-256color",
		"LC_ALL":          "C.UTF-8",
		"NO_PROXY":        "127.0.0.1,localhost",
		"no_proxy":        "127.0.0.1,localhost",
		"KUBECONFIG":      h.Lab.Kubeconfig,
	}
	for k, v := range extra {
		env[k] = v
	}
	out := make([]string, 0, len(env))
	// What the agent finds credentials in must not leak in from the machine
	// the tests run on, whatever the options say.
	for _, kv := range os.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if _, ok := env[k]; !ok && credentialVar(k) {
			out = append(out, "-u", k)
		}
	}
	for k, v := range env {
		out = append(out, k+"="+v)
	}

	return out
}

// credentialPrefixes start the variables the agent looks for credentials in.
var credentialPrefixes = []string{"ANTHROPIC_", "OPENAI_", "GEMINI_", "GOOGLE_", "GCLOUD_", "CLOUDSDK_", "CLOUD_ML_", "VERTEX_"}

func credentialVar(name string) bool {
	for _, p := range credentialPrefixes {
		if strings.HasPrefix(name, p) {
			return true
		}
	}

	return false
}

func (h *Harness) writeFiles(opts Options) string { //nolint:gocritic // options are a value type by design.
	dir, err := os.MkdirTemp("", "k9s-e2e-")
	if err != nil {
		h.t.Fatalf("e2e: %v", err)
	}
	h.t.Cleanup(func() { _ = os.RemoveAll(dir) })

	files := map[string]string{"config.yaml": defaultConfig}
	if opts.Config != "" {
		files["config.yaml"] = opts.Config
	}
	if opts.Plugins != "" {
		files["plugins.yaml"] = opts.Plugins
	}
	if opts.Hotkeys != "" {
		files["hotkeys.yaml"] = opts.Hotkeys
	}
	for k, v := range opts.Files {
		files[k] = v
	}
	for name, content := range files {
		h.write(filepath.Join(dir, "config", name), content)
	}
	for _, d := range []string{"home", "logs", "kubecache"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o750); err != nil {
			h.t.Fatalf("e2e: %v", err)
		}
	}

	return dir
}

func (h *Harness) write(path, content string) {
	h.t.Helper()

	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		h.t.Fatalf("e2e: %v", err)
	}
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		h.t.Fatalf("e2e: %v", err)
	}
}

// tmuxConf writes the tmux configuration: no status line, so the pane has the
// requested size, and a pane that stays after k9s exits, so its status is known.
func (h *Harness) tmuxConf() {
	h.write(filepath.Join(h.Dir, "tmux.conf"), "set -g status off\nset -g remain-on-exit on\nset -g history-limit 2000\n")
}

// Tmux runs a tmux command against the harness' terminal and returns its
// output, for what the other methods don't cover.
func (h *Harness) Tmux(args ...string) (string, error) {
	return h.tmux(args...)
}

func (h *Harness) tmux(args ...string) (string, error) {
	full := append([]string{"-u", "-L", h.sock, "-f", filepath.Join(h.Dir, "tmux.conf")}, args...)
	cmd := exec.CommandContext(context.Background(), "tmux", full...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()

	return out.String(), err
}

// Log returns the k9s log so far.
func (h *Harness) Log() string {
	b, _ := os.ReadFile(filepath.Join(h.Dir, "logs", "k9s.log"))

	return string(b)
}

// Cluster returns the named fake cluster.
func (h *Harness) Cluster(name string) *fakecluster.Cluster {
	h.t.Helper()

	return h.Lab.Cluster(h.t, name)
}

// Stop quits k9s, asserts that it exited cleanly and that its log holds no
// panic, and tears the terminal down. It is called automatically when the test
// completes and is safe to call earlier.
func (h *Harness) Stop() {
	if !h.stopped.CompareAndSwap(false, true) {
		return
	}
	t := h.t
	t.Helper()

	dead, status := h.exitStatus()
	if !dead {
		dead, status = h.Quit(DefaultTimeout)
		if !dead {
			t.Errorf("e2e: k9s did not quit within %s", DefaultTimeout)
		}
	}
	if dead && status != "0" {
		t.Errorf("e2e: k9s exited with status %s", status)
	}
	if strings.Contains(h.Log(), "panic") {
		t.Errorf("e2e: the k9s log mentions a panic")
	}
	if t.Failed() {
		t.Logf("e2e: last screen and scrollback (%dx%d):\n%s", h.cols, h.rows, h.scrollback())
		t.Logf("e2e: k9s log:\n%s", h.Log())
		if dir := os.Getenv("E2E_SCREENS_DIR"); dir != "" {
			h.SaveScreen(dir, strings.ReplaceAll(t.Name(), "/", "_")+"-final")
		}
	}
	_, _ = h.tmux("kill-server")
}

// Quit presses Ctrl-C, which quits from any view, and waits for k9s to exit. The
// key is sent again only while something is still drawn, as a dialog or a
// prompt may take the first one: once k9s tore its screen down, a Ctrl-C is a
// signal to a process that is shutting down. It reports whether k9s exited, and
// with what status.
func (h *Harness) Quit(timeout time.Duration) (dead bool, status string) {
	deadline := time.Now().Add(timeout)
	for next := time.Now(); time.Now().Before(deadline); time.Sleep(pollEvery) {
		if time.Now().After(next) && strings.TrimSpace(h.Screen()) != "" {
			_, _ = h.tmux("send-keys", "-t", session, "C-c")
			next = time.Now().Add(500 * time.Millisecond)
		}
		if dead, status = h.exitStatus(); dead {
			return dead, status
		}
	}

	return false, ""
}

// exitStatus reports whether k9s has exited, and with what status.
func (h *Harness) exitStatus() (dead bool, status string) {
	b, err := os.ReadFile(filepath.Join(h.Dir, "status"))
	if err != nil || len(bytes.TrimSpace(b)) == 0 {
		return false, ""
	}

	return true, string(bytes.TrimSpace(b))
}

func (h *Harness) capture(ansi bool) string {
	args := []string{"capture-pane", "-p", "-t", session}
	if ansi {
		args = append(args, "-e")
	}
	out, err := h.tmux(args...)
	if err != nil {
		return "<no screen: " + strings.TrimSpace(out) + ">"
	}

	return out
}

// scrollback returns the screen and the lines that scrolled off it, which is
// where k9s leaves the reason when it fails to start.
func (h *Harness) scrollback() string {
	out, err := h.tmux("capture-pane", "-p", "-S", "-", "-t", session)
	if err != nil {
		return "<no screen: " + strings.TrimSpace(out) + ">"
	}

	return out
}

// Screen returns the current screen as plain text.
func (h *Harness) Screen() string {
	return h.capture(false)
}

// ScreenANSI returns the current screen with its colors, as escape sequences.
func (h *Harness) ScreenANSI() string {
	return h.capture(true)
}

// SaveScreen writes the current screen to dir as name.txt and, with colors,
// as name.ansi, for people to look at (cat name.ansi in a terminal).
func (h *Harness) SaveScreen(dir, name string) {
	h.t.Helper()

	if err := os.MkdirAll(dir, 0o750); err != nil {
		h.t.Errorf("e2e: %v", err)
		return
	}
	for ext, ansi := range map[string]bool{".txt": false, ".ansi": true} {
		if err := os.WriteFile(filepath.Join(dir, name+ext), []byte(h.capture(ansi)), 0o600); err != nil {
			h.t.Errorf("e2e: %v", err)
		}
	}
}

// Keys sends text to k9s as typed characters.
func (h *Harness) Keys(s string) {
	h.t.Helper()

	if s == "" {
		return
	}
	if out, err := h.tmux("send-keys", "-t", session, "-l", "--", s); err != nil {
		h.t.Fatalf("e2e: unable to send keys: %v\n%s", err, out)
	}
}

// Type sends text, pressing Enter for each newline: Type(":pods\n").
func (h *Harness) Type(s string) {
	h.t.Helper()

	lines := strings.Split(s, "\n")
	for i, l := range lines {
		h.Keys(l)
		if i < len(lines)-1 {
			h.Press("Enter")
		}
	}
}

var tmuxKeys = map[string]string{
	"backtab": "BTab", "enter": "Enter", "esc": "Escape", "escape": "Escape", "tab": "Tab", "space": "Space",
	"backspace": "BSpace", "delete": "DC", "up": "Up", "down": "Down", "left": "Left", "right": "Right",
	"home": "Home", "end": "End", "pgup": "PageUp", "pgdn": "PageDown",
}

// Press sends named keys: "Enter", "Esc", "Tab", "Up", "Ctrl-D", "Shift-L",
// "Alt-x", "F5". A single character is sent as is.
func (h *Harness) Press(keys ...string) {
	h.t.Helper()

	for _, k := range keys {
		name, literal := translateKey(k)
		if name == "" {
			h.t.Fatalf("e2e: unknown key %q", k)
		}
		args := []string{"send-keys", "-t", session}
		if literal {
			args = append(args, "-l", "--")
		}
		if out, err := h.tmux(append(args, name)...); err != nil {
			h.t.Fatalf("e2e: unable to press %q: %v\n%s", k, err, out)
		}
	}
}

var fnKey = regexp.MustCompile(`^[Ff]([1-9]|1[012])$`)

func translateKey(k string) (name string, literal bool) {
	lower := strings.ToLower(k)
	switch {
	case tmuxKeys[lower] != "":
		return tmuxKeys[lower], false
	case fnKey.MatchString(k):
		return strings.ToUpper(k), false
	case strings.HasPrefix(lower, "ctrl-") && len(k) > 5:
		return "C-" + strings.ToLower(k[5:]), false
	case strings.HasPrefix(lower, "alt-") && len(k) > 4:
		return "M-" + k[4:], false
	case strings.HasPrefix(lower, "shift-") && len(k) == 7:
		return strings.ToUpper(k[6:]), true
	case len([]rune(k)) == 1:
		return k, true
	}

	return "", false
}

// A matcher is a string, which must appear on the screen, or a regexp.
func matcher(t testing.TB, want any) (match func(string) bool, what string) {
	t.Helper()

	switch w := want.(type) {
	case string:
		return func(s string) bool { return strings.Contains(s, w) }, fmt.Sprintf("%q", w)
	case *regexp.Regexp:
		return w.MatchString, "/" + w.String() + "/"
	}
	t.Fatalf("e2e: a matcher is a string or a *regexp.Regexp, not %T", want)

	return nil, ""
}

func limitOf(d []time.Duration) time.Duration {
	if len(d) > 0 {
		return d[0]
	}

	return DefaultTimeout
}

// WaitUntil polls the screen until ok returns true. On timeout it fails the
// test with what was being waited for and the last screen.
func (h *Harness) WaitUntil(what string, ok func(screen string) bool, timeout ...time.Duration) string {
	h.t.Helper()

	limit := limitOf(timeout)
	deadline := time.Now().Add(limit)
	for {
		s := h.Screen()
		if ok(s) {
			return s
		}
		if dead, status := h.exitStatus(); dead {
			h.t.Fatalf("e2e: k9s exited with status %s while waiting for %s, screen:\n%s", status, what, h.scrollback())
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("e2e: timed out after %s waiting for %s, screen:\n%s", limit, what, s)
		}
		time.Sleep(pollEvery)
	}
}

// WaitFor waits until the screen contains a string or matches a regexp.
func (h *Harness) WaitFor(want any, timeout ...time.Duration) string {
	h.t.Helper()

	ok, what := matcher(h.t, want)

	return h.WaitUntil("the screen to show "+what, ok, timeout...)
}

// WaitFlash waits for a message in k9s' flash line, given as the parts it must
// hold. A flash goes away after a moment and may be gone before the next poll,
// so an error flash also counts when the log has it.
func (h *Harness) WaitFlash(parts ...string) {
	h.t.Helper()

	has := func(s string) bool {
		for _, p := range parts {
			if !strings.Contains(s, p) {
				return false
			}
		}

		return true
	}
	h.WaitUntil(fmt.Sprintf("the flash %q", parts), func(screen string) bool {
		if has(screen) {
			return true
		}
		for _, l := range strings.Split(h.Log(), "\n") {
			if strings.Contains(l, "Flash error") && has(l) {
				return true
			}
		}

		return false
	})
}

// WaitGone waits until a string or regexp is no longer on the screen.
func (h *Harness) WaitGone(want any, timeout ...time.Duration) string {
	h.t.Helper()

	ok, what := matcher(h.t, want)

	return h.WaitUntil(what+" to leave the screen", func(s string) bool { return !ok(s) }, timeout...)
}

// Eventually polls cond, for what happens in the fake clusters rather than on
// the screen. On timeout it fails the test with msg and the last screen.
func (h *Harness) Eventually(msg string, cond func() bool, timeout ...time.Duration) {
	h.t.Helper()

	limit := limitOf(timeout)
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			h.t.Fatalf("e2e: timed out after %s waiting for %s, screen:\n%s", limit, msg, h.Screen())
		}
		time.Sleep(pollEvery)
	}
}

// Never fails the test if cond becomes true within d. It is for asserting that
// something does not happen, so it necessarily waits for the whole d: keep it
// short and pair it with a wait for a positive sign first.
func (h *Harness) Never(msg string, cond func() bool, d time.Duration) {
	h.t.Helper()

	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			h.t.Fatalf("e2e: %s, screen:\n%s", msg, h.Screen())
		}
		time.Sleep(pollEvery)
	}
}

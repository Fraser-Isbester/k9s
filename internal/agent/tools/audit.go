// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package tools

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/slogs"
)

// What an audit record says about the decision on a call and how it ended.
const (
	DecisionNA       = "n/a"
	DecisionApproved = "approved"
	DecisionAuto     = "auto"
	DecisionDenied   = "denied"
	DecisionRefused  = "refused"

	OutcomeOK       = "ok"
	OutcomeError    = "error"
	OutcomeRefused  = "refused"
	OutcomeDenied   = "denied"
	OutcomeCanceled = "canceled"
)

// maxAuditSize is the size past which the audit log is rotated.
const maxAuditSize = 10 << 20

// Record is the audit entry of a tool call. It never holds results, nor the
// arguments themselves: only their digest.
type Record struct {
	At          time.Time     `json:"at"`
	Source      string        `json:"source"`
	Session     string        `json:"session"`
	Tool        string        `json:"tool"`
	Cluster     string        `json:"cluster,omitempty"`
	Verb        string        `json:"verb,omitempty"`
	Object      string        `json:"object,omitempty"`
	Mutating    bool          `json:"mutating"`
	Decision    string        `json:"decision"`
	Reason      string        `json:"reason,omitempty"`
	Outcome     string        `json:"outcome"`
	Error       string        `json:"error,omitempty"`
	Elapsed     time.Duration `json:"elapsedNs"`
	ResultBytes int           `json:"resultBytes"`
	Truncated   bool          `json:"truncated,omitempty"`
	ArgsDigest  string        `json:"argsDigest"`
}

// Auditor records tool calls.
type Auditor interface {
	Record(*Record)
}

type nopAuditor struct{}

func (nopAuditor) Record(*Record) {}

// FileAuditor writes records as JSON lines to a file readable by its owner only.
type FileAuditor struct {
	path string

	mx sync.Mutex
	f  *os.File
}

var _ Auditor = (*FileAuditor)(nil)

// NewFileAuditor opens the audit log, creating it and its directory if needed.
func NewFileAuditor(path string) (*FileAuditor, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("audit log directory: %w", err)
	}
	a := &FileAuditor{path: path}
	if err := a.open(); err != nil {
		return nil, err
	}

	return a, nil
}

func (a *FileAuditor) open() error {
	f, err := os.OpenFile(a.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("audit log %s: %w", a.path, err)
	}
	a.f = f

	return nil
}

// Record implements Auditor. A failure to write is logged, never fatal: a
// broken log must not turn a refusal into a change.
func (a *FileAuditor) Record(r *Record) {
	line, err := json.Marshal(r)
	if err != nil {
		slog.Error("Unable to encode audit record", slogs.Error, err)
		return
	}

	a.mx.Lock()
	defer a.mx.Unlock()

	a.rotate()
	if _, err := a.f.Write(append(line, '\n')); err != nil {
		slog.Error("Unable to write audit record", slogs.Error, err)
	}
}

// rotate moves a log that grew too large to path.1.
func (a *FileAuditor) rotate() {
	fi, err := a.f.Stat()
	if err != nil || fi.Size() < maxAuditSize {
		return
	}
	_ = a.f.Close()
	if err := os.Rename(a.path, a.path+".1"); err != nil {
		slog.Error("Unable to rotate audit log", slogs.Error, err)
	}
	if err := a.open(); err != nil {
		slog.Error("Unable to reopen audit log", slogs.Error, err)
	}
}

// Close closes the file.
func (a *FileAuditor) Close() error {
	a.mx.Lock()
	defer a.mx.Unlock()

	return a.f.Close()
}

// Path returns where the log is written.
func (a *FileAuditor) Path() string { return a.path }

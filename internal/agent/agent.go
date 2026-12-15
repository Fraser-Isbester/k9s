// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

// Package agent models a conversation with a language model that reads and
// changes the clusters of a k9s session through tools.
//
// It holds the domain types and the interfaces that the panel, the loop, the
// providers and the tools meet at. It has no behavior of its own.
package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/fleet"
)

// ---------------------------------------------------------------- transcript

// EntryKind tells what a transcript entry is.
type EntryKind int

// Transcript entry kinds.
const (
	EntryUser EntryKind = iota
	EntryAssistant
	EntryTool
	EntryNotice
)

// ToolStatus is where a tool call is in its life.
type ToolStatus int

// Tool call states.
const (
	ToolPending          ToolStatus = iota // the model is still writing the call
	ToolAwaitingApproval                   // the user was asked
	ToolRunning
	ToolDone
	ToolFailed
	ToolDenied   // the user said no
	ToolRefused  // the guard said no: read-only, writes off, unknown or unhealthy cluster
	ToolCanceled // the turn was canceled before the call finished
)

// NoticeLevel is the severity of a notice entry.
type NoticeLevel int

// Notice levels.
const (
	NoticeInfo NoticeLevel = iota
	NoticeWarn
	NoticeError
)

// Action is what a tool call does, in the terms a person checks before approving it.
type Action struct {
	Verb     string   // list, logs, scale, delete...
	Object   string   // "deploy default/api → 3"
	Cluster  string   // kube context, blank if the call is not about one cluster
	Clusters []string // cross-cluster reads (drift)
	Mutating bool
}

// ToolActivity is the state of one tool call, shown as a line of the transcript.
type ToolActivity struct {
	CallID  string
	Tool    string
	Action  Action
	Status  ToolStatus
	Note    string // one-line outcome: "42 rows", "truncated", the error
	Detail  string // redacted, capped result or error, for the expanded view
	Elapsed time.Duration
}

// Entry is a line of the transcript. Text is plain: hosts escape it.
type Entry struct {
	ID    int
	Kind  EntryKind
	Text  string
	Level NoticeLevel
	Tool  *ToolActivity
	At    time.Time
}

// -------------------------------------------------------------------- events

// EventKind tells what happened to a conversation.
type EventKind int

// Event kinds.
const (
	EventTurnStarted  EventKind = iota
	EventEntryAdded             // Entry is new
	EventTextAppended           // Text was appended to entry EntryID
	EventEntryUpdated           // Entry replaces the entry with the same ID
	EventTurnEnded              // Stop tells why; Err is set if the turn failed
	EventReset                  // the transcript was cleared
	EventInfoChanged            // Info() changed
)

// StopReason tells why a model response or a turn ended.
type StopReason int

// Stop reasons.
const (
	StopEnd StopReason = iota
	StopToolUse
	StopMaxTokens
	StopMaxSteps
	StopCanceled
	StopRefusal
	StopError
)

// Usage counts the tokens a request consumed.
type Usage struct{ InputTokens, OutputTokens int }

// Event is a change to a conversation. Which fields are set depends on Kind.
type Event struct {
	Kind    EventKind
	Entry   Entry
	EntryID int
	Text    string
	Stop    StopReason
	Err     error
	Usage   Usage
}

// ServerInfo is the state of an external tool server.
type ServerInfo struct {
	Name  string
	Tools int
	Err   error
}

// Info describes a conversation for display.
type Info struct {
	Provider, Model string
	Endpoint        string // host results are sent to
	Tools           int
	Servers         []ServerInfo
	AutoApproved    []string
	// AutoMode approves the changes of every context without asking, but for
	// those that always ask: see SetAutoMode.
	AutoMode      bool
	WritesEnabled bool
}

// Conversation errors.
var (
	ErrBusy   = errors.New("a turn is already running")
	ErrClosed = errors.New("the conversation is closed")
)

// Conversation is a chat with tool use. Methods are safe for concurrent use and
// never block on the network.
type Conversation interface {
	// Submit starts a turn. It returns ErrBusy while a turn runs.
	Submit(text string) error
	// Cancel stops the running turn: the stream is closed, a pending approval
	// is withdrawn, a running tool's context is canceled.
	Cancel()
	// Reset cancels, then forgets the transcript, the history and the auto-approvals.
	// Events of the canceled turn that arrive later are dropped.
	Reset()
	// Busy reports whether a turn is running.
	Busy() bool
	// Transcript returns a copy of the entries.
	Transcript() []Entry
	// Subscribe registers fn. Events are delivered in order on a goroutine of the
	// conversation, with no lock held; fn must not block.
	Subscribe(fn func(Event)) (unsubscribe func())
	// Info describes the conversation; EventInfoChanged tells when it changes.
	Info() Info
	// SetAutoApprove lets writes to a context skip the confirmation for this
	// conversation. Only the host's user may call it: no tool can. Deletes and
	// exec always ask. It fails for unknown or read-only contexts.
	SetAutoApprove(contextName string, on bool) error
	// SetAutoMode runs changes without asking, on every context that is not
	// read-only. Deletes, exec, and changes to RBAC, Secrets or cluster-scoped
	// objects still ask. Only the host's user may call it. It fails when writes
	// are disabled. Reset leaves it as it is.
	SetAutoMode(on bool) error
	// Close ends the conversation and releases its resources.
	Close() error
}

// ---------------------------------------------------------------- host side

// Decision is the answer of a person to an approval request.
type Decision int

// Decisions.
const (
	Deny Decision = iota
	ApproveOnce
	ApproveContext // and auto-approve this context from now on
)

// Approval is what the user is asked to confirm.
type Approval struct {
	Tool     string
	Action   Action
	Summary  string // "replicas 2 → 3"
	Detail   string // diff of live vs dry-run, argv, manifest list; redacted and capped
	CanTrust bool   // false for delete and exec
}

// Approver asks the user to confirm a change.
type Approver interface {
	// Approve asks the user. It returns ctx's error if ctx ends first.
	Approve(ctx context.Context, a *Approval) (Decision, error)
}

// RowRef names a row of the current view. Cluster is blank for the current context.
// A row that stands for the object on several clusters names none: Clusters
// lists those that have it, and Cluster is blank because it is not the current
// context's.
type RowRef struct {
	Cluster, Namespace, Name string
	Clusters                 []string
}

// Text says what the row is: its cluster, if it has one, and its path. A row of
// several clusters says which.
func (r *RowRef) Text() string {
	name := r.Name
	if r.Namespace != "" {
		name = r.Namespace + "/" + name
	}
	if r.Clusters != nil {
		return fmt.Sprintf("%s (one row for the object on %d clusters: %s)", name, len(r.Clusters), strings.Join(r.Clusters, ", "))
	}
	if r.Cluster != "" {
		return r.Cluster + " " + name
	}

	return name
}

// ViewSnapshot is what the user is looking at.
type ViewSnapshot struct {
	Command   string // as typed, e.g. "pods"
	GVR       string
	Namespace string
	Cluster   string // the cluster a view is pinned to, if any
	Filter    string
	Labels    string
	Selected  *RowRef
	Marked    []RowRef
	Excerpt   string // redacted visible excerpt (e.g. logs, YAML, describe)
}

// ViewSource reports the current view.
type ViewSource interface {
	Snapshot(ctx context.Context) (ViewSnapshot, error)
}

// NavTarget describes a k9s view the agent wants to open for the user.
type NavTarget struct {
	View      string
	Cluster   string
	Namespace string
	Resource  string
	Filter    string
}

// Navigator drives the k9s UI to a requested view.
type Navigator interface {
	Navigate(ctx context.Context, target *NavTarget) error
}

// Fleet is what tools read clusters from. *fleet.Fleet satisfies it.
type Fleet interface {
	Sessions() []*fleet.Session
	Get(name fleet.ClusterName) (*fleet.Session, bool)
	// Current returns the session of the current context, nil if it is not one.
	Current() *fleet.Session
}

// Deps is what a host gives a conversation.
type Deps struct {
	Config     *config.Agent
	Fleet      Fleet
	ReadOnly   func(contextName string) bool
	Aliases    func() map[string]string // context -> alias
	RootNS     string                   // Istio root namespace, "" for the default
	View       ViewSource               // nil: no current_view tool
	Navigator  Navigator                // nil: no navigate_view tool
	Approver   Approver
	AuditPath  string
	Source     string // "panel" or "mcp"
	Version    string
	ExtraTools []Named
}

// Opener builds a conversation. The view gets one injected by cmd.
type Opener func(ctx context.Context, d Deps) (Conversation, error)

// ----------------------------------------------------------- provider side

// Role says who wrote a message.
type Role string

// Message roles.
const (
	RoleUser      Role = "user"
	RoleAssistant Role = "assistant"
)

// BlockKind tells what a message block holds.
type BlockKind int

// Block kinds.
const (
	BlockText BlockKind = iota
	BlockToolUse
	BlockToolResult
	// BlockOpaque is a block only its provider understands, such as a thinking
	// block. It is sent back as it came, to the provider that wrote it.
	BlockOpaque
)

// ToolCall is a request of the model to run a tool.
type ToolCall struct {
	ID   string
	Name string
	Args json.RawMessage
}

// ToolResult is the outcome of a tool call, as the model sees it.
type ToolResult struct {
	CallID    string
	Text      string
	IsError   bool
	Truncated bool
}

// Block is a part of a message. Kind says which of Text, Call, Result and Raw is set.
type Block struct {
	Kind   BlockKind
	Text   string
	Call   ToolCall
	Result ToolResult
	// Raw is the block of an opaque kind, as the provider sent it.
	Raw json.RawMessage
	// Provider names who wrote an opaque block; no other provider is sent it.
	Provider string
}

// Message is a turn of the history sent to a provider.
type Message struct {
	Role   Role
	Blocks []Block
}

// ToolSpec advertises a tool to the model.
type ToolSpec struct {
	Name        string
	Description string
	InputSchema json.RawMessage
	Mutating    bool
}

// Request is what a provider sends to the model.
type Request struct {
	System    string
	Messages  []Message
	Tools     []ToolSpec
	MaxTokens int
}

// StreamEventKind tells what a stream event carries.
type StreamEventKind int

// Stream event kinds.
const (
	StreamText      StreamEventKind = iota // Text
	StreamToolStart                        // Call.ID, Call.Name
	StreamDone                             // Message, Stop, Usage
)

// StreamEvent is a piece of a model response.
type StreamEvent struct {
	Kind    StreamEventKind
	Text    string
	Call    ToolCall
	Message Message
	Stop    StopReason
	Usage   Usage
}

// Stream is a model response being received.
type Stream interface {
	// Recv returns the next event, io.EOF after StreamDone.
	Recv() (StreamEvent, error)
	Close() error
}

// Provider talks to a language model endpoint.
type Provider interface {
	Name() string
	Model() string
	Stream(ctx context.Context, r Request) (Stream, error)
}

// ToolSet is a collection of tools the model may call.
type ToolSet interface {
	Specs() []ToolSpec
	// Describe summarizes a call for display; args may be incomplete.
	Describe(c ToolCall) Action
	// Call runs a call; failures are results with IsError, never panics.
	Call(ctx context.Context, c ToolCall) ToolResult
}

// ProviderError is an error answer of a model endpoint.
type ProviderError struct {
	Status     int
	Type       string
	Message    string
	RetryAfter time.Duration
}

// Error implements error.
func (e *ProviderError) Error() string {
	return fmt.Sprintf("provider error %d %s: %s", e.Status, e.Type, e.Message)
}

// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package cmd

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/derailed/k9s/internal/agent/mcp"
	"github.com/derailed/k9s/internal/agent/tools"
	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/fleet"
	"github.com/derailed/k9s/internal/slogs"
	"github.com/lmittmann/tint"
	"github.com/spf13/cobra"
)

const (
	mcpHealthInterval = 15 * time.Second
	mcpRedialTimeout  = 30 * time.Second
	mcpAuditFile      = "agent-audit.log"
	keyWrites         = "writes"

	mcpInstructions = "These tools read a fleet of Kubernetes clusters. " +
		"Every cluster tool needs an explicit cluster, the name of a context: start with list_clusters. " +
		"Results are capped and secrets are redacted."
)

// mcpFlags are the flags of the mcp command that only it knows.
type mcpFlags struct {
	allowWrites []string
	allowExec   bool
	auditLog    string
	maxWrites   int
}

// sharedMCPFlags are the flags of the root command that tell which clusters to
// reach: the mcp command takes them as they are.
var sharedMCPFlags = []string{
	"kubeconfig", "request-timeout", "context", "cluster", "user", "namespace",
	"as", "as-group", "insecure-skip-tls-verify", "certificate-authority",
	"client-key", "client-certificate", "token", "contexts", "fleet",
	"logFile", "logLevel",
}

func mcpCmd() *cobra.Command {
	var f mcpFlags
	cmd := &cobra.Command{
		Use:   "mcp",
		Short: "Serve the clusters to an MCP client over stdio",
		Long: "Serve a fleet of clusters as MCP tools over stdio, for an MCP client to use.\n\n" +
			"Standard output carries the protocol and nothing else. Tools only read, unless\n" +
			"--allow-writes names the contexts that may be changed: then the changing tools\n" +
			"are listed too, for those contexts alone. Every call is audited.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			return runMCP(cmd.Context(), &f)
		},
	}
	cmd.Flags().StringSliceVar(&f.allowWrites, "allow-writes", nil,
		"Comma separated contexts the client may change. Names only, no wildcards. Without it, nothing can be changed")
	cmd.Flags().BoolVar(&f.allowExec, "allow-exec", false,
		"List the exec tool, for the contexts of --allow-writes")
	cmd.Flags().StringVar(&f.auditLog, "audit-log", filepath.Join(filepath.Dir(config.AppLogFile), mcpAuditFile),
		"The file every call is recorded in")
	cmd.Flags().IntVar(&f.maxWrites, "max-writes", tools.DefaultMaxWrites,
		"The most changes one run may make")
	for _, name := range sharedMCPFlags {
		if fl := rootCmd.Flags().Lookup(name); fl != nil {
			cmd.Flags().AddFlag(fl)
		}
	}

	return cmd
}

func runMCP(ctx context.Context, f *mcpFlags) error {
	if len(f.allowWrites) == 0 && f.allowExec {
		return errors.New("--allow-exec needs --allow-writes")
	}
	allowed, err := parseAllowWrites(f.allowWrites)
	if err != nil {
		return err
	}

	// The protocol owns the real stdout: whatever else prints goes to stderr.
	proto := os.Stdout
	os.Stdout = os.Stderr

	if lerr := config.InitLocs(); lerr != nil {
		return lerr
	}
	logFile, err := os.OpenFile(*k9sFlags.LogFile, os.O_CREATE|os.O_APPEND|os.O_WRONLY, data.DefaultFileMod)
	if err != nil {
		return fmt.Errorf("log file %q init failed: %w", *k9sFlags.LogFile, err)
	}
	defer func() { _ = logFile.Close() }()
	slog.SetDefault(slog.New(tint.NewTextHandler(logFile, &tint.Options{
		Level:      parseLevel(*k9sFlags.LogLevel),
		TimeFormat: time.RFC3339,
		NoColor:    true,
	})))
	slog.Info("🐶 K9s MCP server starting up...")

	cfg, err := loadConfiguration()
	if cfg == nil {
		return err
	}
	if err != nil {
		slog.Warn("Fail to load global/context configuration", slogs.Error, err)
	}
	sel := cfg.FleetSelection()
	if sel.Primary == "" || len(sel.Contexts) == 0 {
		return errors.New("no context to serve: set a current context, or pass --context, --contexts or --fleet")
	}
	for _, name := range allowed {
		if !slices.Contains(sel.Contexts, name) {
			return fmt.Errorf("--allow-writes names %q, which is not one of the clusters served (%s)", name, strings.Join(sel.Contexts, ", "))
		}
	}
	conn := cfg.GetConnection()
	if conn == nil {
		return fmt.Errorf("no connection for context %q", sel.Primary)
	}

	auditor, err := tools.NewFileAuditor(f.auditLog)
	if err != nil {
		return err
	}
	defer func() { _ = auditor.Close() }()

	ctx, stop := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer stop()

	fl := fleet.New(conn.Config(), fleet.Options{
		ProxyFor:  cfg.K9s.ContextProxy,
		FailAfter: int(cfg.K9s.MaxConnRetry),
		OnReady:   func(s *fleet.Session) { activateMCPSession(cfg, s) },
	})
	defer fl.Close()
	s, err := fl.Adopt(conn, nil)
	if err != nil {
		slog.Error("Unable to adopt the primary connection", slogs.Error, err)
	} else {
		if perr := fl.SetPrimary(s.Name()); perr != nil {
			slog.Error("Unable to set the primary cluster", slogs.Error, perr)
		}
		if s.Health() == fleet.Ready {
			activateMCPSession(cfg, s)
		}
	}
	others := slices.DeleteFunc(slices.Clone(sel.Contexts), func(c string) bool { return c == conn.ActiveContext() })
	if derr := fl.Dial(ctx, others...); derr != nil {
		return derr
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		watchFleet(ctx, fl)
	}()

	reg := tools.New(&tools.Options{
		Fleet:         fl,
		ReadOnly:      cfg.IsReadOnlyFor,
		Aliases:       func() map[string]string { return cfg.FleetSelection().Aliases },
		RootNS:        cfg.K9s.IstioRootNamespace(),
		Approver:      tools.Preauthorized{},
		Auditor:       auditor,
		Writes:        len(allowed) > 0,
		AllowedWrites: namesSet(allowed),
		AllowExec:     f.allowExec,
		MaxWrites:     f.maxWrites,
		Source:        "mcp",
	})
	srv := mcp.NewServer(reg, mcp.Implementation{Name: "k9s", Version: version})
	srv.Instructions = mcpInstructions
	srv.OnClient = func(c mcp.Implementation) { reg.SetSource("mcp:" + c.Name) }

	slog.Info("MCP server ready", slogs.Count, len(sel.Contexts), keyWrites, allowed)
	err = srv.Serve(ctx, mcp.NewStdio(os.Stdin, proto))
	stop()
	wg.Wait()

	return err
}

// parseAllowWrites checks the contexts that may be changed are named one by one.
func parseAllowWrites(names []string) ([]string, error) {
	out := make([]string, 0, len(names))
	for _, n := range names {
		n = strings.TrimSpace(n)
		switch {
		case n == "":
			return nil, errors.New("--allow-writes has an empty context name")
		case strings.ContainsAny(n, "*?[]"):
			return nil, fmt.Errorf("--allow-writes takes context names, not patterns: %q", n)
		}
		if !slices.Contains(out, n) {
			out = append(out, n)
		}
	}

	return out, nil
}

func namesSet(names []string) map[string]bool {
	m := make(map[string]bool, len(names))
	for _, n := range names {
		m[n] = true
	}

	return m
}

// activateMCPSession starts what the tools read through for a connected session.
func activateMCPSession(cfg *config.Config, s *fleet.Session) {
	f := s.Factory()
	if f == nil {
		return
	}
	f.Terminate()
	f.Start(cfg.ActiveNamespace())
	if err := s.Meta().LoadResources(f); err != nil {
		slog.Warn("Unable to load resources", slogs.Context, s.Context(), slogs.Error, err)
	}
}

// watchFleet checks the clusters on a timer and dials again those that are gone.
func watchFleet(ctx context.Context, fl *fleet.Fleet) {
	tick := time.NewTicker(mcpHealthInterval)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		for _, s := range fl.Sessions() {
			if s.Conn() != nil && s.Health() != fleet.Failed {
				s.Check()
				continue
			}
			rctx, cancel := context.WithTimeout(ctx, mcpRedialTimeout)
			if err := fl.Redial(rctx, s.Name()); err != nil {
				slog.Debug("Unable to dial cluster again", slogs.Context, s.Context(), slogs.Error, err)
			}
			cancel()
		}
	}
}

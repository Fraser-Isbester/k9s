// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package provider

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/config"
	"github.com/google/shlex"
)

const keyCommandTimeout = 15 * time.Second

// runCommand runs argv without a shell and returns its stdout. Tests replace it.
var runCommand = func(ctx context.Context, argv []string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, keyCommandTimeout)
	defer cancel()

	var out bytes.Buffer
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Stdout = &out
	err := cmd.Run()

	return out.Bytes(), err
}

// keySource resolves the API key once and keeps it in memory only.
type keySource struct {
	cfg *config.Agent

	mx  sync.Mutex
	key string
	ok  bool
}

// get returns the key, blank if none is configured. Errors name the variable
// or the command, never what was read.
func (k *keySource) get(ctx context.Context) (string, error) {
	k.mx.Lock()
	defer k.mx.Unlock()

	if k.ok {
		return k.key, nil
	}
	key, err := k.resolve(ctx)
	if err != nil {
		return "", err
	}
	k.key, k.ok = key, true

	return key, nil
}

func (k *keySource) resolve(ctx context.Context) (string, error) {
	switch {
	case k.cfg.APIKeyEnv != "":
		v := strings.TrimSpace(os.Getenv(k.cfg.APIKeyEnv))
		if v == "" {
			return "", fmt.Errorf("environment variable %s is not set or empty", k.cfg.APIKeyEnv)
		}

		return v, nil
	case k.cfg.APIKeyCommand != "":
		argv, err := shlex.Split(k.cfg.APIKeyCommand)
		if err != nil || len(argv) == 0 {
			return "", errors.New("apiKeyCommand is not a valid command line")
		}
		out, err := runCommand(ctx, argv)
		if err != nil {
			return "", fmt.Errorf("apiKeyCommand %q failed: %s", argv[0], exitText(err))
		}
		v := strings.TrimSpace(string(out))
		if v == "" {
			return "", fmt.Errorf("apiKeyCommand %q printed nothing", argv[0])
		}

		return v, nil
	}

	return "", nil
}

// exitText describes a command failure without anything the command printed.
func exitText(err error) string {
	var ee *exec.ExitError
	switch {
	case errors.As(err, &ee):
		return fmt.Sprintf("exit status %d", ee.ExitCode())
	case errors.Is(err, context.DeadlineExceeded):
		return "timed out"
	case errors.Is(err, exec.ErrNotFound):
		return "command not found"
	}

	return "could not run"
}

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

	"cloud.google.com/go/auth"
	"cloud.google.com/go/auth/credentials"
	"github.com/derailed/k9s/internal/config"
	"github.com/google/shlex"
)

const (
	keyCommandTimeout = 15 * time.Second
	// keyCommandTTL is how long the output of apiKeyCommand is used. Short
	// lived tokens, such as those of ant auth, are fetched again after it.
	keyCommandTTL = 5 * time.Minute

	cloudPlatformScope = "https://www.googleapis.com/auth/cloud-platform"
)

// detectADC finds the application default credentials. Tests replace it.
var detectADC = func() (auth.TokenProvider, error) {
	return credentials.DetectDefault(&credentials.DetectOptions{Scopes: []string{cloudPlatformScope}})
}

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
	at  time.Time
	ok  bool
	adc auth.TokenProvider
}

// get returns the key, blank if none is configured. Errors name the variable
// or the command, never what was read.
func (k *keySource) get(ctx context.Context) (string, error) {
	k.mx.Lock()
	defer k.mx.Unlock()

	if k.cfg.Vertex != nil {
		return k.vertexToken(ctx)
	}
	if k.ok && (k.cfg.APIKeyCommand == "" || time.Since(k.at) < keyCommandTTL) {
		return k.key, nil
	}
	key, err := k.resolve(ctx)
	if err != nil {
		return "", err
	}
	k.key, k.at, k.ok = key, time.Now(), true

	return key, nil
}

// vertexToken is an access token of the application default credentials,
// which cache and refresh it themselves.
func (k *keySource) vertexToken(ctx context.Context) (string, error) {
	if k.adc == nil {
		tp, err := detectADC()
		if err != nil {
			return "", fmt.Errorf("no Google application default credentials: run gcloud auth application-default login (%w)", err)
		}
		k.adc = tp
	}
	tok, err := k.adc.Token(ctx)
	if err != nil {
		return "", fmt.Errorf("getting a Google access token: %w", err)
	}

	return tok.Value, nil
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

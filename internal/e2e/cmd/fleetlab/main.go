// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

//go:build e2e

// Command fleetlab starts fake clusters with seed data and prints how to point
// k9s at them, so a feature can be looked at without a real fleet.
package main

import (
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"

	"github.com/derailed/k9s/internal/e2e"
	"github.com/derailed/k9s/internal/fakecluster"
)

// tb implements the part of testing.TB the fake clusters use, backed by the
// process instead of a test run.
type tb struct {
	testing.TB

	mx       sync.Mutex
	cleanups []func()
}

func (*tb) Helper()      {}
func (*tb) Name() string { return "fleetlab" }

func (b *tb) Cleanup(fn func()) {
	b.mx.Lock()
	defer b.mx.Unlock()

	b.cleanups = append(b.cleanups, fn)
}

func (b *tb) TempDir() string {
	d, err := os.MkdirTemp("", "fleetlab-")
	if err != nil {
		b.Fatalf("%v", err)
	}
	b.Cleanup(func() { _ = os.RemoveAll(d) })

	return d
}

func (*tb) Fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "fleetlab: "+format+"\n", args...)
	os.Exit(1)
}

func (b *tb) close() {
	b.mx.Lock()
	defer b.mx.Unlock()

	for i := len(b.cleanups) - 1; i >= 0; i-- {
		b.cleanups[i]()
	}
}

func main() {
	n := flag.Int("clusters", 3, "number of fake clusters")
	pods := flag.Int("pods", 20, "pods seeded in each cluster")
	flag.Parse()
	if *n < 1 || *pods < 0 {
		fmt.Fprintln(os.Stderr, "fleetlab: -clusters must be at least 1 and -pods at least 0")
		os.Exit(2)
	}

	b := &tb{}
	defer b.close()
	lab := e2e.NewLab(b, e2e.SpecsFor(*n))
	lab.Each(func(name string, c *fakecluster.Cluster) {
		e2e.SeedNamespaces(c, "default", "kube-system", "apps")
		e2e.SeedPods(c, "default", "web-"+name, *pods)
		e2e.SeedPods(c, "kube-system", "dns-"+name, 2)
		e2e.SeedDeployments(c, "default", "web-"+name, "nginx:1.27", 2)
	})

	dir := filepath.Join(filepath.Dir(lab.Kubeconfig), "k9s")
	if err := os.MkdirAll(dir, 0o750); err != nil {
		b.Fatalf("%v", err)
	}
	fmt.Printf("kubeconfig: %s\n\n", lab.Kubeconfig)
	fmt.Println("Run k9s in another terminal, with an isolated configuration:")
	fmt.Printf("\n  K9S_CONFIG_DIR=%s K9S_LOGS_DIR=%s \\\n", dir, dir)
	fmt.Printf("  k9s --kubeconfig %s --contexts %s\n\n", lab.Kubeconfig, strings.Join(lab.Names(), ","))
	fmt.Printf("Single cluster:\n\n  K9S_CONFIG_DIR=%s K9S_LOGS_DIR=%s \\\n", dir, dir)
	fmt.Printf("  k9s --kubeconfig %s --context %s\n", lab.Kubeconfig, lab.Names()[0])
	fmt.Println("\nCtrl-C to stop the clusters.")

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
	<-sig
}

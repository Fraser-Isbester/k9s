// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// testDir is the directory of the files these tests write. Packages run in
// parallel and must not share it.
var testDir = filepath.Join(os.TempDir(), fmt.Sprintf("k9s-test-%d", os.Getpid()))

func TestMain(m *testing.M) {
	code := m.Run()
	_ = os.RemoveAll(testDir)
	os.Exit(code)
}

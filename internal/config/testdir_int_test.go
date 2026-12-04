// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config

import (
	"fmt"
	"os"
	"path/filepath"
)

// testDir is the directory of the files these tests write, see the external
// tests.
var testDir = filepath.Join(os.TempDir(), fmt.Sprintf("k9s-test-%d", os.Getpid()))

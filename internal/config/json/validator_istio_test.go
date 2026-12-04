// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package json_test

import (
	"os"
	"testing"

	"github.com/derailed/k9s/internal/config/json"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateK9sIstio(t *testing.T) {
	uu := map[string]struct {
		f   string
		err string
	}{
		"happy":     {f: "testdata/k9s/istio.yaml"},
		"blank":     {f: "testdata/k9s/istio_blank_root.yaml", err: "String length must be greater than or equal to 1"},
		"bad-type":  {f: "testdata/k9s/istio_bad_root.yaml", err: "Invalid type. Expected: string, given: integer"},
		"extra-key": {f: "testdata/k9s/istio_extra_key.yaml", err: "Additional property root is not allowed"},
	}

	v := json.NewValidator()
	for k := range uu {
		u := uu[k]
		t.Run(k, func(t *testing.T) {
			bb, err := os.ReadFile(u.f)
			require.NoError(t, err)
			err = v.Validate(json.K9sSchema, bb)
			if u.err == "" {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			assert.Contains(t, err.Error(), u.err)
		})
	}
}

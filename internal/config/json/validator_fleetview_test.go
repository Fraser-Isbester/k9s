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

func TestValidateK9sFleetView(t *testing.T) {
	uu := map[string]struct {
		f   string
		err string
	}{
		"happy":       {f: "testdata/k9s/fleetview.yaml"},
		"bad-grouped": {f: "testdata/k9s/fleetview_bad_grouped.yaml", err: "Invalid type. Expected: boolean, given: string"},
		"blank":       {f: "testdata/k9s/fleetview_blank.yaml", err: "String length must be greater than or equal to 1"},
		"extra-key":   {f: "testdata/k9s/fleetview_extra_key.yaml", err: "Additional property group is not allowed"},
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

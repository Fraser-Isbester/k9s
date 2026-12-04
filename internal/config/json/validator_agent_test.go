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

func TestValidateK9sAgent(t *testing.T) {
	uu := map[string]struct {
		f   string
		err string
	}{
		"anthropic":       {f: "testdata/k9s/agent.yaml"},
		"openai":          {f: "testdata/k9s/agent_openai.yaml"},
		"literal-key":     {f: "testdata/k9s/agent_literal_key.yaml", err: "Additional property apiKey is not allowed"},
		"literal-key-env": {f: "testdata/k9s/agent_literal_key_env.yaml", err: "Does not match pattern"},
		"both-keys":       {f: "testdata/k9s/agent_both_keys.yaml", err: "Must not validate the schema"},
		"no-model":        {f: "testdata/k9s/agent_no_model.yaml", err: "model is required"},
		"bad-provider":    {f: "testdata/k9s/agent_bad_provider.yaml", err: "must be one of the following"},
		"auth-header":     {f: "testdata/k9s/agent_auth_header.yaml", err: "Authorization"},
		"bad-steps":       {f: "testdata/k9s/agent_bad_steps.yaml", err: "less than or equal to 64"},
		"bad-server-name": {f: "testdata/k9s/agent_bad_server_name.yaml", err: "Does not match pattern"},
		"extra-key":       {f: "testdata/k9s/agent_extra_key.yaml", err: "Additional property temperature is not allowed"},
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

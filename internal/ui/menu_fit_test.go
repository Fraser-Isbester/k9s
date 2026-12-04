// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package ui

import (
	"testing"

	"github.com/derailed/k9s/internal/config"
	"github.com/derailed/k9s/internal/model"
	"github.com/stretchr/testify/assert"
)

func TestMenuDropsWholeColumnsToFit(t *testing.T) {
	hh := model.MenuHints{
		{Mnemonic: "0", Description: "all", Visible: true},
		{Mnemonic: "a", Description: "Attach", Visible: true},
		{Mnemonic: "b", Description: "Back", Visible: true},
		{Mnemonic: "c", Description: "Copy", Visible: true},
		{Mnemonic: "d", Description: "Describe", Visible: true},
		{Mnemonic: "e", Description: "Edit", Visible: true},
		{Mnemonic: "f", Description: "Fire", Visible: true},
		{Mnemonic: "g", Description: "Go", Visible: true},
	}
	m := NewMenu(config.NewStyles())

	m.HydrateMenu(hh)
	all := m.GetColumnCount()
	assert.Equal(t, 3, all)

	m.width = 1000
	m.HydrateMenu(hh)
	assert.Equal(t, all, m.GetColumnCount(), "nothing is dropped where there is room")

	// The numbers fit, the hints after them do not.
	m.width = 16
	m.HydrateMenu(hh)
	assert.Equal(t, 1, m.GetColumnCount())
	assert.Contains(t, m.GetCell(0, 0).Text, "all")

	m.width = 3
	m.HydrateMenu(hh)
	assert.Zero(t, m.GetColumnCount(), "a hint is whole or not there")
}

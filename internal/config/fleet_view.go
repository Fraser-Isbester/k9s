// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config

import (
	"fmt"
	"slices"
)

// FleetView tunes how the tables of a fleet are shown.
type FleetView struct {
	// Grouped tells if the rows of the same object on several clusters are shown
	// as one. It is on unless it says otherwise.
	Grouped *bool `json:"grouped,omitempty" yaml:"grouped,omitempty"`
	// Ungrouped names more resources than k9s does whose rows stay one per cluster.
	Ungrouped []string `json:"ungrouped,omitempty" yaml:"ungrouped,omitempty"`
}

// FleetGrouped tells if the tables of a fleet show a row per object.
func (k *K9s) FleetGrouped() bool {
	k.mx.RLock()
	defer k.mx.RUnlock()

	return k.FleetView == nil || k.FleetView.Grouped == nil || *k.FleetView.Grouped
}

// FleetUngrouped returns the resources whose rows stay one per cluster in a
// fleet, besides those k9s leaves alone.
func (k *K9s) FleetUngrouped() []string {
	k.mx.RLock()
	defer k.mx.RUnlock()

	if k.FleetView == nil {
		return nil
	}

	return slices.Clone(k.FleetView.Ungrouped)
}

// SetFleetGrouped tells if the tables of a fleet show a row per object, and
// writes the config file. If it can't be written, the setting is kept for the
// session all the same, and the error says so.
func (c *Config) SetFleetGrouped(on bool) error {
	c.K9s.mx.Lock()
	if c.K9s.FleetView == nil {
		c.K9s.FleetView = new(FleetView)
	}
	c.K9s.FleetView.Grouped = &on
	c.K9s.mx.Unlock()

	if err := c.SaveFile(AppConfigFile); err != nil {
		return fmt.Errorf("unable to save the setting to %s: %w", AppConfigFile, err)
	}

	return nil
}

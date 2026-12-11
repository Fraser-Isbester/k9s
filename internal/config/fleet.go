// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"regexp"
	"slices"
	"strings"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/tcell/v2"
	"gopkg.in/yaml.v3"
	"k8s.io/cli-runtime/pkg/genericclioptions"
)

// Fleet names a group of kube contexts k9s connects to at once.
type Fleet struct {
	// Contexts lists the kubeconfig contexts that are members of the fleet.
	Contexts []string `json:"contexts" yaml:"contexts"`
	// Aliases maps a member context to a short display name.
	Aliases map[string]string `json:"aliases,omitempty" yaml:"aliases,omitempty"`
	// Colors maps a member context to a display color.
	Colors map[string]string `json:"colors,omitempty" yaml:"colors,omitempty"`
	// Metrics binds the members of the fleet to a metrics source.
	Metrics *data.MetricsBinding `json:"metrics,omitempty" yaml:"metrics,omitempty"`
}

// FleetSelection is what the runtime needs to dial.
type FleetSelection struct {
	// Name is the fleet name, empty for an ad-hoc fleet or a single context.
	Name string
	// Contexts are the ordered, de-duplicated member contexts. Always at
	// least one, unless no context is configured at all.
	Contexts []string
	// Current is the member the app's own connection starts on.
	Current string
	// Aliases maps member contexts to short display names.
	Aliases map[string]string
	// Colors maps member contexts to display colors.
	Colors map[string]string
}

// IsFleet returns true if more than one context is selected.
func (s FleetSelection) IsFleet() bool {
	return len(s.Contexts) > 1
}

// FleetSelection returns the selection resolved at startup.
func (c *Config) FleetSelection() FleetSelection {
	c.mx.RLock()
	defer c.mx.RUnlock()

	return c.fleet
}

// SetFleetSelection records the selection to use.
func (c *Config) SetFleetSelection(s FleetSelection) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.fleet = s
}

// fleetNameRX is what a fleet can be called: it has to survive being typed as
// `fleet:<name>` in a command and written as a YAML key.
var fleetNameRX = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,62}$`)

// ValidateFleetName checks a name is one a fleet can be saved under.
func ValidateFleetName(name string) error {
	if !fleetNameRX.MatchString(name) {
		return fmt.Errorf("invalid fleet name %q: use up to 63 letters, digits, '.', '_' or '-', starting with a letter or digit", name)
	}

	return nil
}

// FleetNames returns the sorted fleet names found in the config file at path.
// Any failure yields no names.
func FleetNames(path string) []string {
	bb, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	var cfg Config
	if err := yaml.Unmarshal(bb, &cfg); err != nil || cfg.K9s == nil {
		return nil
	}

	return slices.Sorted(maps.Keys(cfg.K9s.Fleets))
}

// ResolveFleet turns flags, config and kubeconfig into a validated selection.
// When neither --contexts nor --fleet is set, the selection is the single
// active context, which is empty if the kubeconfig has none.
func (c *Config) ResolveFleet(flags *Flags, k8sFlags *genericclioptions.ConfigFlags) (FleetSelection, error) {
	if k8sFlags == nil {
		k8sFlags = genericclioptions.NewConfigFlags(client.UsePersistentConfig)
	}
	var (
		given     bool
		adhoc     []string
		fleetName string
	)
	if flags != nil {
		if flags.Contexts != nil {
			given = len(*flags.Contexts) > 0
			adhoc = splitContexts(*flags.Contexts)
		}
		if isStringSet(flags.Fleet) {
			fleetName = *flags.Fleet
		}
	}
	if given && fleetName != "" {
		return FleetSelection{}, errors.New("--contexts and --fleet are mutually exclusive")
	}

	// Persistent flags cache their loader, overrides included, on first use.
	// Reading through them here would freeze the context before the caller
	// pins the context, so read the kubeconfig through flags of our own.
	kf := genericclioptions.NewConfigFlags(false)
	kf.KubeConfig = k8sFlags.KubeConfig
	raw, err := client.NewConfig(kf).RawConfig()
	if err != nil {
		return FleetSelection{}, fmt.Errorf("unable to load kubeconfig: %w", err)
	}
	var ctxFlag string
	if isStringSet(k8sFlags.Context) {
		ctxFlag = *k8sFlags.Context
	}

	if !given && fleetName == "" {
		n := ctxFlag
		if n == "" {
			n = raw.CurrentContext
		}
		sel := FleetSelection{Current: n}
		if n != "" {
			sel.Contexts = []string{n}
		}

		return sel, nil
	}

	sel := FleetSelection{Name: fleetName}
	if fleetName != "" {
		named, err := c.NamedFleet(fleetName)
		if err != nil {
			return FleetSelection{}, err
		}
		sel = named
		adhoc = sel.Contexts
	}
	if len(adhoc) == 0 {
		return FleetSelection{}, errors.New("--contexts does not list any context")
	}
	sel.Contexts = dedupe(adhoc)

	known := make([]string, 0, len(raw.Contexts))
	for n := range raw.Contexts {
		known = append(known, n)
	}
	if ctxFlag != "" && !slices.Contains(sel.Contexts, ctxFlag) && len(unknownContexts(sel.Contexts, known)) == 0 {
		return FleetSelection{}, fmt.Errorf("--context %q is not a member of the selected contexts: %s", ctxFlag, strings.Join(sel.Contexts, ", "))
	}
	// The kubeconfig's current context plays no part: the order given is the
	// user's choice of current context, and the current context may name a deleted
	// cluster or nothing at all.
	sel.Current = PickCurrent(sel.Contexts, ctxFlag)
	if err := ValidateSelection(sel, known); err != nil {
		return FleetSelection{}, err
	}

	return sel, nil
}

// NamedFleet returns the selection of a fleet defined in the config file. Its
// current context is left unset: see PickCurrent.
func (c *Config) NamedFleet(name string) (FleetSelection, error) {
	c.K9s.mx.RLock()
	defer c.K9s.mx.RUnlock()

	f, ok := c.K9s.Fleets[name]
	if !ok || f == nil {
		return FleetSelection{}, fmt.Errorf("fleet %q not found in config, available fleets: %s", name, availableFleets(c.K9s.Fleets))
	}
	ctxs := dedupe(splitContexts(f.Contexts))
	if len(ctxs) == 0 {
		return FleetSelection{}, fmt.Errorf("fleet %q does not list any context", name)
	}

	return FleetSelection{
		Name:     name,
		Contexts: ctxs,
		Aliases:  maps.Clone(f.Aliases),
		Colors:   maps.Clone(f.Colors),
	}, nil
}

// FleetNames returns the sorted names of the fleets defined in the config.
func (c *Config) FleetNames() []string {
	c.K9s.mx.RLock()
	defer c.K9s.mx.RUnlock()

	return slices.Sorted(maps.Keys(c.K9s.Fleets))
}

// HasFleet returns true if a fleet of that name is defined in the config.
func (c *Config) HasFleet(name string) bool {
	c.K9s.mx.RLock()
	defer c.K9s.mx.RUnlock()

	return c.K9s.Fleets[name] != nil
}

// FleetDef returns a copy of the fleet defined under a name.
func (c *Config) FleetDef(name string) (Fleet, bool) {
	c.K9s.mx.RLock()
	defer c.K9s.mx.RUnlock()

	f := c.K9s.Fleets[name]
	if f == nil {
		return Fleet{}, false
	}

	return Fleet{
		Contexts: slices.Clone(f.Contexts),
		Aliases:  maps.Clone(f.Aliases),
		Colors:   maps.Clone(f.Colors),
		Metrics:  cloneBinding(f.Metrics),
	}, true
}

// SaveFleet defines a fleet from a selection and writes the config file. The
// aliases and colors of the selected contexts are kept, with the contexts in
// their current order. If the file can't be written, the fleet is not defined.
func (c *Config) SaveFleet(name string, sel FleetSelection) error {
	if err := ValidateFleetName(name); err != nil {
		return err
	}
	if len(sel.Contexts) < 2 {
		return errors.New("a fleet needs at least two contexts")
	}
	f := &Fleet{
		Contexts: slices.Clone(sel.Contexts),
		Aliases:  restrictTo(sel.Aliases, sel.Contexts),
		Colors:   restrictTo(sel.Colors, sel.Contexts),
	}

	return c.writeFleets(func(ff map[string]*Fleet) {
		// Saving a fleet again must not forget what else was said about it.
		if prev := ff[name]; prev != nil {
			f.Metrics = prev.Metrics
		}
		ff[name] = f
	})
}

// DeleteFleet removes a fleet from the config and writes the config file.
func (c *Config) DeleteFleet(name string) error {
	if !c.HasFleet(name) {
		return fmt.Errorf("fleet %q not found in config, available fleets: %s", name, strings.Join(c.FleetNames(), ", "))
	}

	return c.writeFleets(func(ff map[string]*Fleet) { delete(ff, name) })
}

// writeFleets applies a change to a copy of the fleets and keeps it only if
// the config file could be written.
func (c *Config) writeFleets(change func(map[string]*Fleet)) error {
	c.K9s.mx.Lock()
	prev := c.K9s.Fleets
	next := maps.Clone(prev)
	if next == nil {
		next = make(map[string]*Fleet)
	}
	change(next)
	if len(next) == 0 {
		next = nil
	}
	c.K9s.Fleets = next
	c.K9s.mx.Unlock()

	if err := c.SaveFile(AppConfigFile); err != nil {
		c.K9s.mx.Lock()
		c.K9s.Fleets = prev
		c.K9s.mx.Unlock()

		return fmt.Errorf("unable to save the fleet to %s: %w", AppConfigFile, err)
	}

	return nil
}

func cloneBinding(b *data.MetricsBinding) *data.MetricsBinding {
	if b == nil {
		return nil
	}
	c := *b

	return &c
}

func restrictTo(m map[string]string, keys []string) map[string]string {
	var out map[string]string
	for _, k := range keys {
		if v, ok := m[k]; ok {
			if out == nil {
				out = make(map[string]string)
			}
			out[k] = v
		}
	}

	return out
}

// PickCurrent returns the first of the preferred contexts that is a member, or
// else the first member.
func PickCurrent(contexts []string, preferred ...string) string {
	for _, p := range preferred {
		if p != "" && slices.Contains(contexts, p) {
			return p
		}
	}
	if len(contexts) == 0 {
		return ""
	}

	return contexts[0]
}

func unknownContexts(contexts, known []string) []string {
	var unknown []string
	for _, n := range contexts {
		if !slices.Contains(known, n) {
			unknown = append(unknown, n)
		}
	}

	return unknown
}

// ValidateSelection checks a selection is one k9s can run: it names at least
// one context, each exists in known, none is repeated, the current context is a member
// and aliases and colors only decorate members without colliding.
func ValidateSelection(sel FleetSelection, known []string) error {
	if len(sel.Contexts) == 0 {
		return errors.New("no context selected")
	}
	if unknown := unknownContexts(sel.Contexts, known); len(unknown) > 0 {
		return fmt.Errorf("contexts not found in kubeconfig: %s", strings.Join(unknown, ", "))
	}
	if d := dedupe(sel.Contexts); len(d) != len(sel.Contexts) {
		var dups []string
		for i, n := range sel.Contexts {
			if slices.Contains(sel.Contexts[:i], n) && !slices.Contains(dups, n) {
				dups = append(dups, n)
			}
		}
		return fmt.Errorf("duplicate contexts: %s", strings.Join(dups, ", "))
	}
	if !slices.Contains(sel.Contexts, sel.Current) {
		return fmt.Errorf("current context %q is not a member of the selected contexts: %s", sel.Current, strings.Join(sel.Contexts, ", "))
	}

	return validateDecorations(sel)
}

func validateDecorations(sel FleetSelection) error {
	var errs error
	for _, k := range slices.Sorted(maps.Keys(sel.Aliases)) {
		if !slices.Contains(sel.Contexts, k) {
			errs = errors.Join(errs, fmt.Errorf("alias key %q is not a context of the fleet", k))
		}
	}
	for _, k := range slices.Sorted(maps.Keys(sel.Colors)) {
		if !slices.Contains(sel.Contexts, k) {
			errs = errors.Join(errs, fmt.Errorf("color key %q is not a context of the fleet", k))
		}
	}
	if errs != nil {
		return errs
	}

	for _, k := range slices.Sorted(maps.Keys(sel.Colors)) {
		if c := sel.Colors[k]; !isColor(c) {
			errs = errors.Join(errs, fmt.Errorf("color %q for context %q is not a color", c, k))
		}
	}

	seen := make(map[string]string, len(sel.Aliases))
	for _, k := range slices.Sorted(maps.Keys(sel.Aliases)) {
		a := sel.Aliases[k]
		if a == "" {
			errs = errors.Join(errs, fmt.Errorf("alias for context %q is empty", k))
			continue
		}
		if prev, ok := seen[a]; ok {
			errs = errors.Join(errs, fmt.Errorf("alias %q is used by both %q and %q", a, prev, k))
		}
		seen[a] = k
		if a != k && slices.Contains(sel.Contexts, a) {
			errs = errors.Join(errs, fmt.Errorf("alias %q of context %q collides with context %q", a, k, a))
		}
	}

	return errs
}

// isColor returns true if a color is one a skin could name: a color name or a
// #rrggbb value.
func isColor(c string) bool {
	return c == string(DefaultColor) || (c != "" && NewColor(c).Color() != tcell.ColorDefault)
}

func availableFleets(ff map[string]*Fleet) string {
	if len(ff) == 0 {
		return "none"
	}

	return strings.Join(slices.Sorted(maps.Keys(ff)), ", ")
}

// splitContexts trims entries, splits comma separated ones and drops blanks.
func splitContexts(ss []string) []string {
	var out []string
	for _, s := range ss {
		for p := range strings.SplitSeq(s, ",") {
			if p = strings.TrimSpace(p); p != "" {
				out = append(out, p)
			}
		}
	}

	return out
}

func dedupe(ss []string) []string {
	out := make([]string, 0, len(ss))
	for _, s := range ss {
		if !slices.Contains(out, s) {
			out = append(out, s)
		}
	}

	return out
}

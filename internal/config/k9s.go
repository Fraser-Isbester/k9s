// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package config

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/derailed/k9s/internal/client"
	"github.com/derailed/k9s/internal/config/data"
	"github.com/derailed/k9s/internal/slogs"
)

type gpuVendors map[string]string

// KnownGPUVendors tracks a set of known GPU vendors.
var KnownGPUVendors = defaultGPUVendors

var defaultGPUVendors = gpuVendors{
	"nvidia":        "nvidia.com/gpu",
	"nvidia-shared": "nvidia.com/gpu.shared",
	"amd":           "amd.com/gpu",
	"intel":         "gpu.intel.com/i915",
}

// K9s tracks K9s configuration options.
type K9s struct {
	LiveViewAutoRefresh bool              `json:"liveViewAutoRefresh" yaml:"liveViewAutoRefresh"`
	GPUVendors          gpuVendors        `json:"gpuVendors" yaml:"gpuVendors"`
	ScreenDumpDir       string            `json:"screenDumpDir" yaml:"screenDumpDir,omitempty"`
	RefreshRate         float32           `json:"refreshRate" yaml:"refreshRate"`
	APIServerTimeout    string            `json:"apiServerTimeout" yaml:"apiServerTimeout"`
	MaxConnRetry        int32             `json:"maxConnRetry" yaml:"maxConnRetry"`
	ReadOnly            bool              `json:"readOnly" yaml:"readOnly"`
	NoExitOnCtrlC       bool              `json:"noExitOnCtrlC" yaml:"noExitOnCtrlC"`
	PortForwardAddress  string            `json:"portForwardAddress" yaml:"portForwardAddress"`
	UI                  UI                `json:"ui" yaml:"ui"`
	SkipLatestRevCheck  bool              `json:"skipLatestRevCheck" yaml:"skipLatestRevCheck"`
	DisablePodCounting  bool              `json:"disablePodCounting" yaml:"disablePodCounting"`
	ShellPod            *ShellPod         `json:"shellPod" yaml:"shellPod"`
	ImageScans          ImageScans        `json:"imageScans" yaml:"imageScans"`
	Logger              Logger            `json:"logger" yaml:"logger"`
	Thresholds          Threshold         `json:"thresholds" yaml:"thresholds"`
	DefaultView         string            `json:"defaultView" yaml:"defaultView"`
	Fleets              map[string]*Fleet `json:"fleets,omitempty" yaml:"fleets,omitempty"`
	Istio               *Istio            `json:"istio,omitempty" yaml:"istio,omitempty"`
	Agent               *Agent            `json:"agent,omitempty" yaml:"agent,omitempty"`
	Metrics             *Metrics          `json:"metrics,omitempty" yaml:"metrics,omitempty"`
	FleetView           *FleetView        `json:"fleetView,omitempty" yaml:"fleetView,omitempty"`
	agentErr            error
	manualRefreshRate   float32
	manualReadOnly      *bool
	manualCommand       *string
	manualScreenDumpDir *string
	refreshRateWarned   bool
	dir                 *data.Dir
	activeContextName   string
	activeConfig        *data.Config
	// activeConfigOf names the context activeConfig was loaded for. It trails
	// activeContextName while a switch is loading the next configuration.
	activeConfigOf string
	conn           client.Connection
	ks             data.KubeSettings
	mx             sync.RWMutex
	contextSwitch  bool
}

// NewK9s create a new K9s configuration.
func NewK9s(conn client.Connection, ks data.KubeSettings) *K9s {
	return &K9s{
		RefreshRate:        defaultRefreshRate,
		GPUVendors:         make(gpuVendors),
		MaxConnRetry:       defaultMaxConnRetry,
		APIServerTimeout:   client.DefaultCallTimeoutDuration.String(),
		ScreenDumpDir:      AppDumpsDir,
		Logger:             NewLogger(),
		Thresholds:         NewThreshold(),
		PortForwardAddress: defaultPFAddress(),
		ShellPod:           NewShellPod(),
		ImageScans:         NewImageScans(),
		dir:                data.NewDir(AppContextsDir),
		conn:               conn,
		ks:                 ks,
	}
}

func (k *K9s) ToggleContextSwitch(b bool) {
	k.mx.Lock()
	defer k.mx.Unlock()

	k.contextSwitch = b
}

func (k *K9s) getContextSwitch() bool {
	k.mx.Lock()
	defer k.mx.Unlock()

	return k.contextSwitch
}

func (k *K9s) resetConnection(conn client.Connection, ks data.KubeSettings) {
	k.mx.Lock()
	defer k.mx.Unlock()

	k.conn, k.ks = conn, ks
}

// ContextProxy returns the proxy configured for a given context, or nil if
// the context has none.
func (k *K9s) ContextProxy(contextName string) (func(*http.Request) (*url.URL, error), error) {
	ct, err := k.peekContext(contextName)
	if err != nil {
		return nil, err
	}
	if ct == nil || ct.Proxy == nil {
		return nil, nil
	}

	return proxyFunc(ct.Proxy.Address), nil
}

func proxyFunc(address string) func(*http.Request) (*url.URL, error) {
	return func(*http.Request) (*url.URL, error) {
		slog.Debug("Using proxy address", slogs.Address, address)
		return url.Parse(address)
	}
}

// Save saves the k9s config to disk.
func (k *K9s) Save(contextName, clusterName string, force bool) error {
	path := filepath.Join(
		AppContextsDir,
		data.SanitizeContextSubpath(clusterName, contextName),
		data.MainConfigFile,
	)

	if _, err := os.Stat(path); errors.Is(err, fs.ErrNotExist) || force {
		slog.Debug("[CONFIG] Saving context config to disk",
			slogs.Path, path,
			slogs.Cluster, k.getActiveConfig().Context.GetClusterName(),
			slogs.Context, k.getActiveContextName(),
		)
		return k.dir.Save(path, k.getActiveConfig())
	}

	return nil
}

// Merge merges k9s configs.
func (k *K9s) Merge(k1 *K9s) {
	if k1 == nil {
		return
	}
	k.mx.Lock()
	defer k.mx.Unlock()

	for k, v := range k1.GPUVendors {
		KnownGPUVendors[k] = v
	}

	k.LiveViewAutoRefresh = k1.LiveViewAutoRefresh
	k.DefaultView = k1.DefaultView
	k.ScreenDumpDir = k1.ScreenDumpDir
	k.RefreshRate = k1.RefreshRate
	k.APIServerTimeout = k1.APIServerTimeout
	k.MaxConnRetry = k1.MaxConnRetry
	k.ReadOnly = k1.ReadOnly
	k.NoExitOnCtrlC = k1.NoExitOnCtrlC
	k.PortForwardAddress = k1.PortForwardAddress
	k.UI = k1.UI
	k.SkipLatestRevCheck = k1.SkipLatestRevCheck
	k.DisablePodCounting = k1.DisablePodCounting
	k.ShellPod = k1.ShellPod
	k.Logger = k1.Logger
	k.ImageScans = k1.ImageScans
	if k1.Thresholds != nil {
		k.Thresholds = k1.Thresholds
	}
	if k1.Fleets != nil {
		k.Fleets = k1.Fleets
	}
	if k1.Istio != nil {
		k.Istio = k1.Istio
	}
	if k1.Agent != nil {
		k.Agent = k1.Agent
	}
	if k1.Metrics != nil {
		k.Metrics = k1.Metrics
	}
	if k1.FleetView != nil {
		k.FleetView = k1.FleetView
	}
}

// AppScreenDumpDir fetch screen dumps dir.
func (k *K9s) AppScreenDumpDir() string {
	d := k.ScreenDumpDir
	if isStringSet(k.manualScreenDumpDir) {
		d = *k.manualScreenDumpDir
		k.ScreenDumpDir = d
	}
	if d == "" {
		d = AppDumpsDir
	}

	return d
}

// ContextScreenDumpDir fetch context specific screen dumps dir.
func (k *K9s) ContextScreenDumpDir() string {
	return filepath.Join(k.AppScreenDumpDir(), k.contextPath())
}

func (k *K9s) contextPath() string {
	if k.getActiveConfig() == nil {
		return "na"
	}

	return data.SanitizeContextSubpath(
		k.getActiveConfig().Context.GetClusterName(),
		k.ActiveContextName(),
	)
}

// Reset resets configuration and context.
func (k *K9s) Reset() {
	k.setActiveConfig("", nil)
	k.setActiveContextName("")
}

// ActiveContextNamespace fetch the context active ns.
func (k *K9s) ActiveContextNamespace() (string, error) {
	// If no context is set, return default namespace
	if k.ActiveContextName() == "" {
		return client.DefaultNamespace, nil
	}
	act, err := k.ActiveContext()
	if err != nil {
		return "", err
	}

	return act.Namespace.Active, nil
}

// ActiveContextName returns the active context name.
func (k *K9s) ActiveContextName() string {
	return k.getActiveContextName()
}

// ActiveContext returns the currently active context.
func (k *K9s) ActiveContext() (*data.Context, error) {
	if cfg := k.getActiveConfig(); cfg != nil && cfg.Context != nil {
		return cfg.Context, nil
	}
	ctxName := k.ActiveContextName()
	if ctxName == "" {
		return nil, errors.New("no active context available")
	}
	ct, err := k.ActivateContext(ctxName)

	return ct, err
}

func (k *K9s) setActiveConfig(contextName string, c *data.Config) {
	k.mx.Lock()
	defer k.mx.Unlock()

	k.activeConfig, k.activeConfigOf = c, contextName
}

func (k *K9s) getActiveConfig() *data.Config {
	k.mx.RLock()
	defer k.mx.RUnlock()

	return k.activeConfig
}

func (k *K9s) setActiveContextName(n string) {
	k.mx.Lock()
	defer k.mx.Unlock()

	k.activeContextName = n
}

func (k *K9s) getActiveContextName() string {
	k.mx.RLock()
	defer k.mx.RUnlock()

	return k.activeContextName
}

// ContextFor returns the configuration of a context, which need not be the
// active one, without making it so. A context that has none stored yet is
// given the defaults.
func (k *K9s) ContextFor(contextName string) (*data.Context, error) {
	if contextName == "" || contextName == k.ActiveContextName() {
		return k.ActiveContext()
	}

	return k.peekContext(contextName)
}

// ContextNamespace returns the namespace a context is active in once switched
// to, without switching: as ActivateContext has it, the one its kubeconfig
// context names wins over the one saved for it.
func (k *K9s) ContextNamespace(contextName string) (string, error) {
	if contextName == "" || contextName == k.ActiveContextName() {
		return k.ActiveContextNamespace()
	}
	k.mx.RLock()
	ks := k.ks
	k.mx.RUnlock()
	if ks == nil {
		return "", fmt.Errorf("no configuration available for context %q", contextName)
	}
	kct, err := ks.GetContext(contextName)
	if err != nil {
		return "", err
	}
	if kct.Namespace != client.BlankNamespace {
		return kct.Namespace, nil
	}
	ct, err := k.peekContext(contextName)
	if err != nil {
		return "", err
	}
	if ct.Namespace == nil || ct.Namespace.Active == client.BlankNamespace {
		return client.DefaultNamespace, nil
	}

	return ct.Namespace.Active, nil
}

// peekContext reads the configuration of a context and changes nothing: it
// neither activates the context nor writes its defaults. It is safe to call
// while the active context is being switched, when the active one has no
// configuration loaded for a moment.
func (k *K9s) peekContext(contextName string) (*data.Context, error) {
	k.mx.RLock()
	ks, dir, active, of := k.ks, k.dir, k.activeConfig, k.activeConfigOf
	k.mx.RUnlock()
	// The loaded configuration is matched by the context it was loaded for,
	// not by the active name: mid-switch the two name different contexts.
	if active != nil && active.Context != nil && contextName == of {
		return active.Context, nil
	}
	if ks == nil || dir == nil {
		return nil, fmt.Errorf("no configuration available for context %q", contextName)
	}
	ct, err := ks.GetContext(contextName)
	if err != nil {
		return nil, err
	}
	cfg, err := dir.Peek(contextName, ct)
	if errors.Is(err, fs.ErrNotExist) {
		return data.NewConfig(ct).Context, nil
	}
	if err != nil {
		return nil, err
	}
	if cfg.Context == nil {
		return data.NewConfig(ct).Context, nil
	}

	return cfg.Context, nil
}

// ActivateContext initializes the active context if not present.
func (k *K9s) ActivateContext(contextName string) (*data.Context, error) {
	k.setActiveContextName(contextName)
	ct, err := k.ks.GetContext(contextName)
	if err != nil {
		return nil, err
	}

	cfg, err := k.dir.Load(contextName, ct)
	if err != nil {
		return nil, err
	}
	k.setActiveConfig(contextName, cfg)

	if cfg.Context.Proxy != nil {
		k.ks.SetProxy(proxyFunc(cfg.Context.Proxy.Address))

		if k.conn != nil && k.conn.Config() != nil {
			// We get on this branch when the user switches the context and k9s
			// already has an API connection object so we just set the proxy to
			// avoid recreation using client.InitConnection
			k.conn.Config().SetProxy(proxyFunc(cfg.Context.Proxy.Address))

			if !k.conn.CheckConnectivity() {
				return nil, fmt.Errorf("unable to connect to context %q", contextName)
			}
		}
	}

	k.Validate(k.conn, contextName, ct.Cluster)
	// If the context specifies a namespace, use it!
	if ns := ct.Namespace; ns != client.BlankNamespace {
		k.getActiveConfig().Context.Namespace.Active = ns
	} else if k.getActiveConfig().Context.Namespace.Active == "" {
		k.getActiveConfig().Context.Namespace.Active = client.DefaultNamespace
	}
	if k.getActiveConfig().Context == nil {
		return nil, fmt.Errorf("context activation failed for: %s", contextName)
	}

	return k.getActiveConfig().Context, nil
}

// Reload reloads the context config from disk.
func (k *K9s) Reload() error {
	// Switching context skipping reload...
	if k.getContextSwitch() {
		return nil
	}
	ctxName := k.getActiveContextName()
	if ctxName == "" {
		return errors.New("no active context available")
	}
	ct, err := k.ks.GetContext(ctxName)
	if err != nil {
		return err
	}

	cfg, err := k.dir.Load(ctxName, ct)
	if err != nil {
		return err
	}
	// Validated before it is published: validation may fill in the context,
	// which readers of the published configuration look at unlocked.
	cfg.Validate(k.conn, ctxName, ct.Cluster)
	k.setActiveConfig(ctxName, cfg)

	return nil
}

// Override overrides k9s config from cli args.
func (k *K9s) Override(k9sFlags *Flags) {
	if k9sFlags.RefreshRate != nil && *k9sFlags.RefreshRate != DefaultRefreshRate {
		k.manualRefreshRate = float32(*k9sFlags.RefreshRate)
	}

	k.UI.manualHeadless = k9sFlags.Headless
	k.UI.manualLogoless = k9sFlags.Logoless
	k.UI.manualCrumbsless = k9sFlags.Crumbsless
	k.UI.manualSplashless = k9sFlags.Splashless
	k.UI.manualInvert = k9sFlags.Invert
	if k9sFlags.ReadOnly != nil && *k9sFlags.ReadOnly {
		k.manualReadOnly = k9sFlags.ReadOnly
	}
	if k9sFlags.Write != nil && *k9sFlags.Write {
		var falseVal bool
		k.manualReadOnly = &falseVal
	}
	k.manualCommand = k9sFlags.Command
	k.manualScreenDumpDir = k9sFlags.ScreenDumpDir
}

// IsHeadless returns headless setting.
func (k *K9s) IsHeadless() bool {
	if IsBoolSet(k.UI.manualHeadless) {
		return true
	}

	return k.UI.Headless
}

// IsLogoless returns logoless setting.
func (k *K9s) IsLogoless() bool {
	if IsBoolSet(k.UI.manualLogoless) {
		return true
	}

	return k.UI.Logoless
}

// IsCrumbsless returns crumbsless setting.
func (k *K9s) IsCrumbsless() bool {
	if IsBoolSet(k.UI.manualCrumbsless) {
		return true
	}

	return k.UI.Crumbsless
}

// IsSplashless returns splashless setting.
func (k *K9s) IsSplashless() bool {
	if IsBoolSet(k.UI.manualSplashless) {
		return true
	}

	return k.UI.Splashless
}

// IsInvert returns invert setting.
func (k *K9s) IsInvert() bool {
	if IsBoolSet(k.UI.manualInvert) {
		return true
	}

	return k.UI.Invert
}

// Logo returns the configured header logo ascii art.
func (k *K9s) Logo() string {
	if cfg := k.getActiveConfig(); cfg != nil {
		if art := cfg.Logo(); strings.TrimSpace(art) != "" {
			return art
		}
	}
	k.mx.RLock()
	defer k.mx.RUnlock()
	if strings.TrimSpace(k.UI.Logo) == "" {
		return ""
	}

	return k.UI.Logo
}

// GetRefreshRate returns the current refresh rate.
func (k *K9s) GetRefreshRate() float32 {
	k.mx.Lock()
	defer k.mx.Unlock()

	rate := k.RefreshRate
	if k.manualRefreshRate != 0 {
		rate = k.manualRefreshRate
	}
	if rate < DefaultRefreshRate {
		if !k.refreshRateWarned {
			slog.Warn("Refresh rate is below minimum, capping to minimum value",
				slogs.Requested, float64(rate),
				slogs.Minimum, float64(DefaultRefreshRate))
			k.refreshRateWarned = true
		}
		return DefaultRefreshRate
	}
	return rate
}

// RefreshDuration returns the refresh rate as a time.Duration.
func (k *K9s) RefreshDuration() time.Duration {
	return time.Duration(k.GetRefreshRate() * float32(time.Second))
}

// IsReadOnly returns the readonly setting.
func (k *K9s) IsReadOnly() bool {
	ro := k.ReadOnly
	if cfg := k.getActiveConfig(); cfg != nil && cfg.Context.ReadOnly != nil {
		ro = *cfg.Context.ReadOnly
	}
	if k.manualReadOnly != nil {
		ro = *k.manualReadOnly
	}

	return ro
}

// IsReadOnlyFor returns the readonly setting of a given context, which need not
// be the active one. Precedence is that of IsReadOnly: the command line flags,
// then the context's own configuration, then the global setting. A context
// whose configuration can't be read follows the global setting.
func (k *K9s) IsReadOnlyFor(contextName string) bool {
	if contextName == "" || contextName == k.ActiveContextName() {
		return k.IsReadOnly()
	}

	ro := k.ReadOnly
	k.mx.RLock()
	ks, dir := k.ks, k.dir
	k.mx.RUnlock()
	if ks != nil && dir != nil {
		if ct, err := ks.GetContext(contextName); err == nil {
			if cfg, err := dir.Peek(contextName, ct); err == nil && cfg.Context != nil && cfg.Context.ReadOnly != nil {
				ro = *cfg.Context.ReadOnly
			}
		}
	}
	if k.manualReadOnly != nil {
		ro = *k.manualReadOnly
	}

	return ro
}

// Validate the current configuration.
func (k *K9s) Validate(c client.Connection, contextName, clusterName string) {
	if k.RefreshRate <= 0 {
		k.RefreshRate = defaultRefreshRate
	}
	if k.MaxConnRetry <= 0 {
		k.MaxConnRetry = defaultMaxConnRetry
	}

	if a := os.Getenv(envPFAddress); a != "" {
		k.PortForwardAddress = a
	}
	if k.PortForwardAddress == "" {
		k.PortForwardAddress = defaultPFAddress()
	}

	if k.getActiveConfig() == nil {
		_, _ = k.ActivateContext(contextName)
	}
	if k.ShellPod != nil {
		k.ShellPod.Validate()
	}
	k.Logger = k.Logger.Validate()
	k.Thresholds = k.Thresholds.Validate()
	k.validateAgent()

	if cfg := k.getActiveConfig(); cfg != nil {
		cfg.Validate(c, contextName, clusterName)
	}
}

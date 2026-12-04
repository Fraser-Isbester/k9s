// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of K9s

package client

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"

	"k8s.io/cli-runtime/pkg/genericclioptions"
	restclient "k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/client-go/tools/clientcmd/api"
)

const (
	// DefaultCallTimeoutDuration is the default api server call timeout duration.
	DefaultCallTimeoutDuration time.Duration = 120 * time.Second

	// UsePersistentConfig caches client config to avoid reloads.
	UsePersistentConfig = true

	defaultQPS   float32 = 50
	defaultBurst         = 100
)

// Version is the k9s build version. It is wired up from the cmd package at
// startup and reported to the API server through the client User-Agent header
// so k9s traffic is identifiable in API server logs, audit events and metrics.
var Version = "dev"

// userAgent returns the User-Agent k9s reports to the API server, e.g.
// "k9s/v0.40.0 (linux/amd64)".
func userAgent() string {
	return fmt.Sprintf("k9s/%s (%s/%s)", Version, runtime.GOOS, runtime.GOARCH)
}

// Config tracks a kubernetes configuration.
// A Config is safe for concurrent use. A Config is bound to a single kube
// context for its lifetime: use ForContext to obtain a Config for another one.
type Config struct {
	flags *genericclioptions.ConfigFlags
	mx    sync.RWMutex
	proxy func(*http.Request) (*url.URL, error)

	metrics *MetricsSpec
}

// NewConfig returns a new k8s config or an error if the flags are invalid.
func NewConfig(f *genericclioptions.ConfigFlags) *Config {
	return &Config{
		flags: f,
	}
}

// CallTimeout returns the call timeout if set or the default if not set.
func (c *Config) CallTimeout() time.Duration {
	flags := c.Flags()
	if !isSet(flags.Timeout) {
		return DefaultCallTimeoutDuration
	}
	dur, err := time.ParseDuration(*flags.Timeout)
	if err != nil {
		return DefaultCallTimeoutDuration
	}

	return dur
}

func (c *Config) RESTConfig() (*restclient.Config, error) {
	cfg, err := c.clientConfig().ClientConfig()
	if err != nil {
		return nil, err
	}
	if cfg.UserAgent == "" {
		cfg.UserAgent = userAgent()
	}
	if proxy := c.getProxy(); proxy != nil {
		cfg.Proxy = proxy
	}
	if cfg.QPS == 0 {
		cfg.QPS = defaultQPS
		cfg.Burst = defaultBurst
	}

	return cfg, nil
}

// Flags returns configuration flags.
func (c *Config) Flags() *genericclioptions.ConfigFlags {
	c.mx.RLock()
	defer c.mx.RUnlock()

	return c.flags
}

// SetMetricsSpec sets how this config's context gets its metrics. nil means metrics-server.
func (c *Config) SetMetricsSpec(s *MetricsSpec) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.metrics = s
}

// MetricsSpec returns how this config's context gets its metrics. nil means metrics-server.
func (c *Config) MetricsSpec() *MetricsSpec {
	if c == nil {
		return nil
	}
	c.mx.RLock()
	defer c.mx.RUnlock()

	return c.metrics
}

func (c *Config) getProxy() func(*http.Request) (*url.URL, error) {
	c.mx.RLock()
	defer c.mx.RUnlock()

	return c.proxy
}

func (c *Config) RawConfig() (api.Config, error) {
	return c.clientConfig().RawConfig()
}

func (c *Config) clientConfig() clientcmd.ClientConfig {
	return c.Flags().ToRawKubeConfigLoader()
}

func (*Config) reset() {}

// pin re-pins this config to an existing context, e.g. after the context
// it points to was renamed.
func (c *Config) pin(name string) error {
	ct, err := c.GetContext(name)
	if err != nil {
		return fmt.Errorf("context %q does not exist", name)
	}

	c.mx.Lock()
	defer c.mx.Unlock()
	c.flags = pinFlags(c.flags, name, ct.Cluster)

	return nil
}

// ForContext returns a new Config pinned to the named context. The receiver is
// left untouched. The kubeconfig location, namespace, timeout, impersonation,
// TLS and token overrides as well as the proxy are carried over. The metrics
// spec is not: it belongs to a context, like the proxy that fleets and context
// switches set again.
func (c *Config) ForContext(name string) (*Config, error) {
	ct, err := c.GetContext(name)
	if err != nil {
		return nil, fmt.Errorf("context %q does not exist", name)
	}

	c.mx.RLock()
	defer c.mx.RUnlock()

	return &Config{flags: pinFlags(c.flags, name, ct.Cluster), proxy: c.proxy}, nil
}

// pinFlags clones the flags that survive a context switch, pinning them to a context.
func pinFlags(src *genericclioptions.ConfigFlags, name, cluster string) *genericclioptions.ConfigFlags {
	flags := genericclioptions.NewConfigFlags(UsePersistentConfig)
	flags.Context, flags.ClusterName = &name, &cluster
	flags.Namespace = cloneStr(src.Namespace)
	flags.Timeout = cloneStr(src.Timeout)
	flags.KubeConfig = cloneStr(src.KubeConfig)
	flags.Impersonate = cloneStr(src.Impersonate)
	flags.ImpersonateUID = cloneStr(src.ImpersonateUID)
	flags.BearerToken = cloneStr(src.BearerToken)
	if src.ImpersonateGroup != nil {
		gg := slices.Clone(*src.ImpersonateGroup)
		flags.ImpersonateGroup = &gg
	}
	if src.Insecure != nil {
		b := *src.Insecure
		flags.Insecure = &b
	}

	return flags
}

func cloneStr(s *string) *string {
	if s == nil {
		return nil
	}
	c := *s

	return &c
}

func (c *Config) Clone(ns string) (*genericclioptions.ConfigFlags, error) {
	flags := genericclioptions.NewConfigFlags(false)
	ct, err := c.CurrentContextName()
	if err != nil {
		return nil, err
	}
	cl, err := c.CurrentClusterName()
	if err != nil {
		return nil, err
	}
	flags.Context, flags.ClusterName = &ct, &cl
	flags.Namespace = &ns
	flags.Timeout = c.Flags().Timeout
	flags.KubeConfig = c.Flags().KubeConfig

	return flags, nil
}

// CurrentClusterName returns the currently active cluster name.
func (c *Config) CurrentClusterName() (string, error) {
	flags := c.Flags()
	if isSet(flags.ClusterName) {
		return *flags.ClusterName, nil
	}
	cfg, err := c.RawConfig()
	if err != nil {
		return "", err
	}

	ct, ok := cfg.Contexts[cfg.CurrentContext]
	if !ok {
		return "", fmt.Errorf("invalid current context specified: %q", cfg.CurrentContext)
	}
	if isSet(flags.Context) {
		ct, ok = cfg.Contexts[*flags.Context]
		if !ok {
			return "", fmt.Errorf("current-cluster - invalid context specified: %q", *flags.Context)
		}
	}

	return ct.Cluster, nil
}

// CurrentContextName returns the currently active config context.
func (c *Config) CurrentContextName() (string, error) {
	if flags := c.Flags(); isSet(flags.Context) {
		return *flags.Context, nil
	}
	cfg, err := c.RawConfig()
	if err != nil {
		return "", fmt.Errorf("fail to load rawConfig: %w", err)
	}

	return cfg.CurrentContext, nil
}

func (c *Config) CurrentContextNamespace() (string, error) {
	name, err := c.CurrentContextName()
	if err != nil {
		return "", err
	}
	context, err := c.GetContext(name)
	if err != nil {
		return "", err
	}

	return context.Namespace, nil
}

// CurrentContext returns the current context configuration.
func (c *Config) CurrentContext() (*api.Context, error) {
	n, err := c.CurrentContextName()
	if err != nil {
		return nil, err
	}
	return c.GetContext(n)
}

// GetContext fetch a given context or error if it does not exist.
func (c *Config) GetContext(n string) (*api.Context, error) {
	cfg, err := c.RawConfig()
	if err != nil {
		return nil, err
	}
	if c, ok := cfg.Contexts[n]; ok {
		return c, nil
	}

	return nil, fmt.Errorf("getcontext - invalid context specified: %q", n)
}

// SetProxy sets the proxy function.
func (c *Config) SetProxy(proxy func(*http.Request) (*url.URL, error)) {
	c.mx.Lock()
	defer c.mx.Unlock()

	c.proxy = proxy
}

// Contexts fetch all available contexts.
func (c *Config) Contexts() (map[string]*api.Context, error) {
	cfg, err := c.RawConfig()
	if err != nil {
		return nil, err
	}

	return cfg.Contexts, nil
}

// DelContext remove a given context from the configuration.
func (c *Config) DelContext(n string) error {
	cfg, err := c.RawConfig()
	if err != nil {
		return err
	}
	delete(cfg.Contexts, n)

	acc, err := c.ConfigAccess()
	if err != nil {
		return err
	}

	return clientcmd.ModifyConfig(acc, cfg, true)
}

// RenameContext renames a context.
func (c *Config) RenameContext(oldCtx, newCtx string) error {
	cfg, err := c.RawConfig()
	if err != nil {
		return err
	}

	if _, ok := cfg.Contexts[newCtx]; ok {
		return fmt.Errorf("context with name %s already exists", newCtx)
	}
	cfg.Contexts[newCtx] = cfg.Contexts[oldCtx]
	delete(cfg.Contexts, oldCtx)
	acc, err := c.ConfigAccess()
	if err != nil {
		return err
	}
	if e := clientcmd.ModifyConfig(acc, cfg, true); e != nil {
		return e
	}
	current, err := c.CurrentContextName()
	if err != nil {
		return err
	}
	if current == oldCtx {
		return c.pin(newCtx)
	}

	return nil
}

// ContextNames fetch all available contexts.
func (c *Config) ContextNames() (map[string]struct{}, error) {
	cfg, err := c.RawConfig()
	if err != nil {
		return nil, err
	}
	cc := make(map[string]struct{}, len(cfg.Contexts))
	for n := range cfg.Contexts {
		cc[n] = struct{}{}
	}

	return cc, nil
}

// CurrentGroupNames retrieves the active group names.
func (c *Config) CurrentGroupNames() ([]string, error) {
	if flags := c.Flags(); areSet(flags.ImpersonateGroup) {
		return *flags.ImpersonateGroup, nil
	}

	return []string{}, errors.New("unable to locate current group")
}

// ImpersonateGroups retrieves the active groups if set on the CLI.
func (c *Config) ImpersonateGroups() (string, error) {
	if flags := c.Flags(); areSet(flags.ImpersonateGroup) {
		return strings.Join(*flags.ImpersonateGroup, ","), nil
	}

	return "", errors.New("no groups set")
}

// ImpersonateUser retrieves the active user name if set on the CLI.
func (c *Config) ImpersonateUser() (string, error) {
	if flags := c.Flags(); isSet(flags.Impersonate) {
		return *flags.Impersonate, nil
	}

	return "", errors.New("no user set")
}

// CurrentUserName retrieves the active user name.
func (c *Config) CurrentUserName() (string, error) {
	flags := c.Flags()
	if isSet(flags.Impersonate) {
		return *flags.Impersonate, nil
	}

	if isSet(flags.AuthInfoName) {
		return *flags.AuthInfoName, nil
	}

	cfg, err := c.RawConfig()
	if err != nil {
		return "", err
	}

	current := cfg.CurrentContext
	if isSet(flags.Context) {
		current = *flags.Context
	}
	if ctx, ok := cfg.Contexts[current]; ok {
		return ctx.AuthInfo, nil
	}

	return "", errors.New("unable to locate current user")
}

// CurrentNamespaceName retrieves the active namespace.
func (c *Config) CurrentNamespaceName() (string, error) {
	ns, overridden, err := c.clientConfig().Namespace()
	if err != nil {
		return BlankNamespace, err
	}
	// Checks if ns is passed is in args.
	if overridden {
		return ns, nil
	}

	// Return ns set in context if any??
	return c.CurrentContextNamespace()
}

// ConfigAccess return the current kubeconfig api server access configuration.
func (c *Config) ConfigAccess() (clientcmd.ConfigAccess, error) {
	return c.clientConfig().ConfigAccess(), nil
}

// ----------------------------------------------------------------------------
// Helpers...

func isSet(s *string) bool {
	return s != nil && *s != ""
}

func areSet(ss *[]string) bool {
	return ss != nil && len(*ss) != 0
}

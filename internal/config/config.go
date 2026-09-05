// Package config loads the gateway's runtime configuration from the
// environment (12-factor style) with production-safe defaults. Every
// duration accepts Go duration syntax ("30s", "1m"); every byte count is
// an integer of bytes.
package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

// MTLSMode controls client-certificate handling on the TLS listener.
type MTLSMode string

const (
	MTLSNone     MTLSMode = "none"     // server TLS only; clients authenticate via API keys
	MTLSOptional MTLSMode = "optional" // request a cert; fingerprint identity when presented
	MTLSRequired MTLSMode = "require"  // refuse connections without a valid client cert
)

// Config is the fully-parsed runtime configuration.
type Config struct {
	// HTTP listener. Always enabled.
	ListenAddr string
	// TLS listener. Disabled when TLSCert/TLSKey are empty.
	TLSListenAddr string
	TLSCert       string
	TLSKey        string
	// MTLS governs client-certificate handling on the TLS listener.
	MTLS MTLSMode
	// ClientCAFile optionally pins the CA pool that client certs must
	// chain to. Empty means the system roots.
	ClientCAFile string
	// UpstreamCAFile pins the CA pool for https upstream connections.
	// Empty means system roots.
	UpstreamCAFile string

	// Redis (distributed limiter backend).
	RedisAddr     string
	RedisPassword string
	RedisDB       int

	// Postgres (tenant/route configuration). Empty DSN switches the
	// gateway to static/demo configuration from the env vars below.
	PostgresDSN string
	// DemoAPIKey seeds the fallback tenant when running without Postgres.
	DemoAPIKey string
	// Static fallback upstreams for the default route.
	UpstreamPrimary string
	UpstreamBackup  string

	// Proxy behavior.
	RequestTimeout time.Duration
	BodyRetryLimit int64

	// Health checking.
	HealthPath     string
	HealthInterval time.Duration
	HealthTimeout  time.Duration
	HealthFails    int32
	HealthPasses   int32

	// Rate limiting.
	RateFailOpen bool
	PerIPLimit   int64
	PerIPWindow  time.Duration

	// Configuration refresh cadence.
	ConfigRefresh time.Duration

	// Metrics pipeline.
	MetricsBuffer  int
	MetricsWorkers int

	// Observability/ops.
	LogLevel        string
	ShutdownTimeout time.Duration

	// Transport tuning (high-jitter backhaul knobs).
	DialTimeout           time.Duration
	KeepAlive             time.Duration
	MaxIdleConns          int
	MaxIdleConnsPerHost   int
	IdleConnTimeout       time.Duration
	TLSHandshakeTimeout   time.Duration
	ResponseHeaderTimeout time.Duration
	ExpectContinueTimeout time.Duration
}

// Load reads the environment, applies defaults, and validates.
func Load() (*Config, error) {
	c := &Config{
		ListenAddr:            env("GW_LISTEN_ADDR", ":8080"),
		TLSListenAddr:         env("GW_TLS_LISTEN_ADDR", ""),
		TLSCert:               env("GW_TLS_CERT", ""),
		TLSKey:                env("GW_TLS_KEY", ""),
		MTLS:                  MTLSMode(env("GW_MTLS", string(MTLSNone))),
		ClientCAFile:          env("GW_CLIENT_CA_FILE", ""),
		UpstreamCAFile:        env("GW_UPSTREAM_CA_FILE", ""),
		RedisAddr:             env("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:         env("REDIS_PASSWORD", ""),
		RedisDB:               envInt("REDIS_DB", 0),
		PostgresDSN:           env("POSTGRES_DSN", ""),
		DemoAPIKey:            env("GW_DEMO_API_KEY", "gw_demo_key_change_me"),
		UpstreamPrimary:       env("GW_UPSTREAM_PRIMARY", "http://127.0.0.1:9001"),
		UpstreamBackup:        env("GW_UPSTREAM_BACKUP", "http://127.0.0.1:9002"),
		RequestTimeout:        envDuration("GW_REQUEST_TIMEOUT", 30*time.Second),
		BodyRetryLimit:        int64(envInt("GW_BODY_RETRY_LIMIT", 1<<20)),
		HealthPath:            env("GW_HEALTH_PATH", "/healthz"),
		HealthInterval:        envDuration("GW_HEALTH_INTERVAL", 5*time.Second),
		HealthTimeout:         envDuration("GW_HEALTH_TIMEOUT", 3*time.Second),
		HealthFails:           int32(envInt("GW_HEALTH_FAILS", 3)),
		HealthPasses:          int32(envInt("GW_HEALTH_PASSES", 2)),
		RateFailOpen:          envBool("GW_RATE_FAIL_OPEN", true),
		PerIPLimit:            int64(envInt("GW_PER_IP_LIMIT", 0)),
		PerIPWindow:           envDuration("GW_PER_IP_WINDOW", time.Minute),
		ConfigRefresh:         envDuration("GW_CONFIG_REFRESH", 30*time.Second),
		MetricsBuffer:         envInt("GW_METRICS_BUFFER", 8192),
		MetricsWorkers:        envInt("GW_METRICS_WORKERS", 2),
		LogLevel:              env("GW_LOG_LEVEL", "info"),
		ShutdownTimeout:       envDuration("GW_SHUTDOWN_TIMEOUT", 30*time.Second),
		DialTimeout:           envDuration("GW_DIAL_TIMEOUT", 5*time.Second),
		KeepAlive:             envDuration("GW_KEEPALIVE", 15*time.Second),
		MaxIdleConns:          envInt("GW_MAX_IDLE_CONNS", 512),
		MaxIdleConnsPerHost:   envInt("GW_MAX_IDLE_CONNS_PER_HOST", 256),
		IdleConnTimeout:       envDuration("GW_IDLE_CONN_TIMEOUT", 90*time.Second),
		TLSHandshakeTimeout:   envDuration("GW_TLS_HANDSHAKE_TIMEOUT", 10*time.Second),
		ResponseHeaderTimeout: envDuration("GW_RESPONSE_HEADER_TIMEOUT", 60*time.Second),
		ExpectContinueTimeout: envDuration("GW_EXPECT_CONTINUE_TIMEOUT", time.Second),
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return c, nil
}

// Validate checks invariants that would otherwise surface as confusing
// runtime failures.
func (c *Config) Validate() error {
	if c.ListenAddr == "" {
		return fmt.Errorf("config: GW_LISTEN_ADDR must not be empty")
	}

	tlsConfigured := c.TLSListenAddr != ""
	if tlsConfigured != (c.TLSCert != "") || tlsConfigured != (c.TLSKey != "") {
		return fmt.Errorf("config: TLS requires GW_TLS_LISTEN_ADDR, GW_TLS_CERT and GW_TLS_KEY together")
	}

	switch c.MTLS {
	case MTLSNone, MTLSOptional, MTLSRequired:
	default:
		return fmt.Errorf("config: GW_MTLS must be none, optional or require (got %q)", c.MTLS)
	}
	if c.MTLS != MTLSNone && !tlsConfigured {
		return fmt.Errorf("config: GW_MTLS=%s requires the TLS listener to be configured", c.MTLS)
	}

	if c.PostgresDSN == "" && c.DemoAPIKey == "" {
		return fmt.Errorf("config: without POSTGRES_DSN, GW_DEMO_API_KEY must seed the fallback tenant")
	}
	if c.UpstreamPrimary == "" {
		return fmt.Errorf("config: GW_UPSTREAM_PRIMARY must not be empty")
	}

	if c.RequestTimeout <= 0 {
		return fmt.Errorf("config: GW_REQUEST_TIMEOUT must be > 0")
	}
	if c.BodyRetryLimit < 1 {
		return fmt.Errorf("config: GW_BODY_RETRY_LIMIT must be >= 1")
	}
	if c.HealthInterval <= 0 || c.HealthTimeout <= 0 {
		return fmt.Errorf("config: health interval/timeout must be > 0")
	}
	if c.HealthFails < 1 || c.HealthPasses < 1 {
		return fmt.Errorf("config: health thresholds must be >= 1")
	}
	if c.ConfigRefresh <= 0 {
		return fmt.Errorf("config: GW_CONFIG_REFRESH must be > 0")
	}
	if c.MetricsBuffer < 1 || c.MetricsWorkers < 1 {
		return fmt.Errorf("config: metrics buffer/workers must be >= 1")
	}
	if c.ShutdownTimeout <= 0 {
		return fmt.Errorf("config: GW_SHUTDOWN_TIMEOUT must be > 0")
	}
	if c.DialTimeout <= 0 || c.KeepAlive <= 0 {
		return fmt.Errorf("config: dial timeout / keepalive must be > 0")
	}
	if c.MaxIdleConns < 1 || c.MaxIdleConnsPerHost < 1 {
		return fmt.Errorf("config: idle pool sizes must be >= 1")
	}

	switch strings.ToLower(c.LogLevel) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("config: GW_LOG_LEVEL must be debug, info, warn or error (got %q)", c.LogLevel)
	}
	return nil
}

// TLSEnabled reports whether the TLS listener should start.
func (c *Config) TLSEnabled() bool { return c.TLSListenAddr != "" }

// env reads a string variable with a default.
func env(key, def string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return def
}

// envInt reads an integer variable with a default.
func envInt(key string, def int) int {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

// envBool reads a boolean variable with a default.
func envBool(key string, def bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return def
	}
	return b
}

// envDuration reads a Go duration ("30s", "1m30s") with a default.
func envDuration(key string, def time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok || v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return def
	}
	return d
}

package config

import (
	"testing"
	"time"
)

func setEnv(t *testing.T, key, val string) {
	t.Helper()
	t.Setenv(key, val)
}

func TestLoadDefaults(t *testing.T) {
	c, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.ListenAddr != ":8080" {
		t.Errorf("ListenAddr = %q", c.ListenAddr)
	}
	if c.RequestTimeout != 30*time.Second {
		t.Errorf("RequestTimeout = %v", c.RequestTimeout)
	}
	if c.BodyRetryLimit != 1<<20 {
		t.Errorf("BodyRetryLimit = %d", c.BodyRetryLimit)
	}
	if c.MTLS != MTLSNone {
		t.Errorf("MTLS = %q", c.MTLS)
	}
	if !c.RateFailOpen {
		t.Error("RateFailOpen should default true")
	}
	if c.MaxIdleConnsPerHost != 256 {
		t.Errorf("MaxIdleConnsPerHost = %d", c.MaxIdleConnsPerHost)
	}
}

func TestLoadOverrides(t *testing.T) {
	setEnv(t, "GW_LISTEN_ADDR", ":9090")
	setEnv(t, "GW_REQUEST_TIMEOUT", "7s")
	setEnv(t, "GW_BODY_RETRY_LIMIT", "4096")
	setEnv(t, "GW_RATE_FAIL_OPEN", "false")
	setEnv(t, "GW_MAX_IDLE_CONNS_PER_HOST", "64")
	setEnv(t, "REDIS_DB", "3")

	c, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if c.ListenAddr != ":9090" {
		t.Errorf("ListenAddr = %q", c.ListenAddr)
	}
	if c.RequestTimeout != 7*time.Second {
		t.Errorf("RequestTimeout = %v", c.RequestTimeout)
	}
	if c.BodyRetryLimit != 4096 {
		t.Errorf("BodyRetryLimit = %d", c.BodyRetryLimit)
	}
	if c.RateFailOpen {
		t.Error("RateFailOpen override not applied")
	}
	if c.MaxIdleConnsPerHost != 64 {
		t.Errorf("MaxIdleConnsPerHost = %d", c.MaxIdleConnsPerHost)
	}
	if c.RedisDB != 3 {
		t.Errorf("RedisDB = %d", c.RedisDB)
	}
}

func TestValidateTLSGrouping(t *testing.T) {
	c, _ := Load()
	c.TLSListenAddr = ":8443" // cert/key missing
	if err := c.Validate(); err == nil {
		t.Fatal("TLS addr without cert/key must be rejected")
	}

	c.TLSCert = "/tmp/c.pem"
	c.TLSKey = "/tmp/k.pem"
	if err := c.Validate(); err != nil {
		t.Fatalf("full TLS config rejected: %v", err)
	}
}

func TestValidateMTLSNeedsTLS(t *testing.T) {
	c, _ := Load()
	c.MTLS = MTLSRequired
	if err := c.Validate(); err == nil {
		t.Fatal("mTLS without a TLS listener must be rejected")
	}

	c.TLSListenAddr = ":8443"
	c.TLSCert = "/tmp/c.pem"
	c.TLSKey = "/tmp/k.pem"
	if err := c.Validate(); err != nil {
		t.Fatalf("mTLS with TLS rejected: %v", err)
	}

	c.MTLS = "sometimes"
	if err := c.Validate(); err == nil {
		t.Fatal("unknown mTLS mode must be rejected")
	}
}

func TestValidateFallbackTenantRequired(t *testing.T) {
	c, _ := Load()
	c.PostgresDSN = "postgres://x"
	c.DemoAPIKey = "" // PG set: demo key may be empty
	if err := c.Validate(); err != nil {
		t.Fatalf("PG mode should not need a demo key: %v", err)
	}

	c.PostgresDSN = ""
	if err := c.Validate(); err == nil {
		t.Fatal("static mode without a demo key must be rejected")
	}
}

func TestValidateMiscBounds(t *testing.T) {
	c, _ := Load()
	c.MetricsBuffer = 0
	if err := c.Validate(); err == nil {
		t.Fatal("metrics buffer 0 must be rejected")
	}

	c, _ = Load()
	c.HealthFails = 0
	if err := c.Validate(); err == nil {
		t.Fatal("health fail threshold 0 must be rejected")
	}

	c, _ = Load()
	c.LogLevel = "verbose"
	if err := c.Validate(); err == nil {
		t.Fatal("unknown log level must be rejected")
	}
}

func TestTLSEnabled(t *testing.T) {
	c, _ := Load()
	if c.TLSEnabled() {
		t.Error("TLS should be disabled by default")
	}
	c.TLSListenAddr = ":8443"
	c.TLSCert = "c"
	c.TLSKey = "k"
	if !c.TLSEnabled() {
		t.Error("TLS should be enabled when addr is set")
	}
}

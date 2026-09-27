package store

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestRegistryInitialLoad(t *testing.T) {
	demoKey := "gw_demo_key"
	src := NewStaticSource(
		[]Tenant{{
			ID: "t1", Name: "one",
			APIKeyHash: HashAPIKey(demoKey),
			RatePerSec: 10, Burst: 20,
			Enabled: true,
		}},
		[]Route{{
			Name: "r1", PathPrefix: "/api",
			PrimaryURL: "http://a:1", BackupURL: "http://b:2",
			Timeout: 3 * time.Second, StripPrefix: true, Enabled: true,
		}},
	)

	reg, err := NewRegistry(context.Background(), src, time.Minute, nil)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	snap := reg.Snapshot()
	if got := snap.TenantsByKeyHash[HashAPIKey(demoKey)]; got == nil || got.ID != "t1" {
		t.Fatalf("tenant not indexed by key hash: %+v", got)
	}
	if len(snap.Routes) != 1 || snap.Routes[0].PathPrefix != "/api" {
		t.Fatalf("routes not loaded: %+v", snap.Routes)
	}
	if snap.Routes[0].Timeout != 3*time.Second {
		t.Errorf("route timeout = %v, want 3s", snap.Routes[0].Timeout)
	}
}

func TestRegistrySkipsDisabled(t *testing.T) {
	src := NewStaticSource(
		[]Tenant{
			{ID: "on", APIKeyHash: HashAPIKey("k-on"), Enabled: true},
			{ID: "off", APIKeyHash: HashAPIKey("k-off"), Enabled: false},
		},
		[]Route{
			{Name: "on", PathPrefix: "/on", PrimaryURL: "http://a", Enabled: true},
			{Name: "off", PathPrefix: "/off", PrimaryURL: "http://b", Enabled: false},
		},
	)

	reg, err := NewRegistry(context.Background(), src, time.Minute, nil)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	snap := reg.Snapshot()

	if _, ok := snap.TenantsByKeyHash[HashAPIKey("k-off")]; ok {
		t.Error("disabled tenant must not be indexed")
	}
	if _, ok := snap.TenantsByKeyHash[HashAPIKey("k-on")]; !ok {
		t.Error("enabled tenant missing")
	}
	for _, rt := range snap.Routes {
		if rt.Name == "off" {
			t.Error("disabled route must not reach the proxy table")
		}
	}
}

func TestRegistryFingerprintIndex(t *testing.T) {
	src := NewStaticSource(
		[]Tenant{{
			ID:              "mtls-tenant",
			APIKeyHash:      HashAPIKey("k"),
			CertFingerprint: "aabbccdd",
			Enabled:         true,
		}},
		nil,
	)
	reg, err := NewRegistry(context.Background(), src, time.Minute, nil)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	if got := reg.Snapshot().TenantsByFingerprint["aabbccdd"]; got == nil {
		t.Fatal("fingerprint index missing tenant")
	}
}

func TestStaticSourceIsolation(t *testing.T) {
	tenants := []Tenant{{ID: "a", Enabled: true}}
	src := NewStaticSource(tenants, nil)
	tenants[0].ID = "mutated"

	got, err := src.Tenants(context.Background())
	if err != nil {
		t.Fatalf("Tenants: %v", err)
	}
	if got[0].ID != "a" {
		t.Fatalf("caller mutation leaked into the source: %q", got[0].ID)
	}
}

func TestRegistryRefreshPicksUpChanges(t *testing.T) {
	src := &mutableSource{
		tenants: []Tenant{{ID: "a", APIKeyHash: HashAPIKey("k1"), Enabled: true}},
	}
	reg, err := NewRegistry(context.Background(), src, 10*time.Millisecond, nil)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reg.StartRefresh(ctx)

	// Mutate the source (under its lock; the refresh goroutine reads it
	// concurrently), then wait for the refresh loop to adopt it.
	src.setTenants([]Tenant{
		{ID: "a", APIKeyHash: HashAPIKey("k1"), Enabled: true},
		{ID: "b", APIKeyHash: HashAPIKey("k2"), Enabled: true},
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if reg.Snapshot().TenantsByKeyHash[HashAPIKey("k2")] != nil {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("refresh loop never picked up the new tenant")
}

// mutableSource is a Source whose contents can be swapped safely while a
// refresh loop reads it.
type mutableSource struct {
	mu      sync.Mutex
	tenants []Tenant
	routes  []Route
}

func (m *mutableSource) setTenants(ts []Tenant) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.tenants = ts
}

func (m *mutableSource) setRoutes(rs []Route) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.routes = rs
}

func (m *mutableSource) Tenants(ctx context.Context) ([]Tenant, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Tenant, len(m.tenants))
	copy(out, m.tenants)
	return out, nil
}

func (m *mutableSource) Routes(ctx context.Context) ([]Route, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Route, len(m.routes))
	copy(out, m.routes)
	return out, nil
}

func TestRegistryKeepsSnapshotOnSourceFailure(t *testing.T) {
	good := NewStaticSource(
		[]Tenant{{ID: "a", APIKeyHash: HashAPIKey("k1"), Enabled: true}},
		[]Route{{Name: "r", PathPrefix: "/", PrimaryURL: "http://a", Enabled: true}},
	)

	// A source that starts failing after the first successful load. The
	// initial load makes two calls (tenants, routes); failAfter=2 lets it
	// through and fails every later refresh.
	boom := &flakySource{Source: good, failAfter: 2}

	reg, err := NewRegistry(context.Background(), boom, 10*time.Millisecond, nil)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	before := reg.Snapshot()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reg.StartRefresh(ctx)
	time.Sleep(100 * time.Millisecond) // several refresh cycles fail

	after := reg.Snapshot()
	if after != before && len(after.Routes) != 1 {
		t.Fatal("failed refresh must keep the last good snapshot")
	}
}

type flakySource struct {
	Source
	calls     int
	failAfter int
}

func (f *flakySource) Tenants(ctx context.Context) ([]Tenant, error) {
	f.calls++
	if f.calls > f.failAfter {
		return nil, context.DeadlineExceeded
	}
	return f.Source.Tenants(ctx)
}

func (f *flakySource) Routes(ctx context.Context) ([]Route, error) {
	f.calls++
	if f.calls > f.failAfter {
		return nil, context.DeadlineExceeded
	}
	return f.Source.Routes(ctx)
}

func TestHashAPIKeyStable(t *testing.T) {
	a := HashAPIKey("gw_test_123")
	b := HashAPIKey("gw_test_123")
	c := HashAPIKey("gw_test_124")
	if a != b {
		t.Fatal("same key must hash identically")
	}
	if a == c {
		t.Fatal("different keys must hash differently")
	}
	if len(a) != 64 {
		t.Fatalf("hash length = %d, want 64 hex chars", len(a))
	}
}

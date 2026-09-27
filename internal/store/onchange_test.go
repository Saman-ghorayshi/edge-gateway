package store

import (
	"context"
	"testing"
	"time"
)

// TestOnChangeFiresOnRefreshAndInitialLoad verifies the callback wiring
// the server relies on for live configuration.
func TestOnChangeFiresOnRefreshAndInitialLoad(t *testing.T) {
	src := &mutableSource{
		tenants: []Tenant{{ID: "a", APIKeyHash: HashAPIKey("k1"), Enabled: true}},
		routes:  []Route{{Name: "r1", PathPrefix: "/r1", PrimaryURL: "http://a", Enabled: true}},
	}

	updates := make(chan *Snapshot, 8)
	reg, err := NewRegistry(context.Background(), src, 10*time.Millisecond, nil)
	if err != nil {
		t.Fatalf("NewRegistry: %v", err)
	}
	// Registered after construction: the initial load must be adopted by
	// the first refresh tick (StartRefresh re-syncs from scratch).
	reg.OnChange(func(snap *Snapshot) { updates <- snap })

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reg.StartRefresh(ctx)

	select {
	case snap := <-updates:
		if len(snap.Routes) != 1 || snap.Routes[0].Name != "r1" {
			t.Fatalf("callback snapshot wrong: %+v", snap.Routes)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnChange never fired for the initial refresh")
	}

	// Change the source; the next refresh must deliver the new state.
	src.setRoutes([]Route{
		{Name: "r1", PathPrefix: "/r1", PrimaryURL: "http://a", Enabled: true},
		{Name: "r2", PathPrefix: "/r2", PrimaryURL: "http://b", Enabled: true},
	})

	select {
	case snap := <-updates:
		if len(snap.Routes) != 2 {
			t.Fatalf("expected 2 routes after change, got %d", len(snap.Routes))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("OnChange never fired after the source changed")
	}
}

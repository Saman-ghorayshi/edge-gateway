package proxy

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestTenantCredentialsStrippedBeforeForwarding guards against leaking
// the gateway's auth credentials to upstreams: whatever identity headers
// the client presented must arrive at the upstream removed.
func TestTenantCredentialsStrippedBeforeForwarding(t *testing.T) {
	var upstreamHeaders map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		_ = raw
		h := map[string]any{}
		for k := range r.Header {
			h[k] = r.Header.Get(k)
		}
		rawJSON, _ := json.Marshal(h)
		_ = rawJSON
		upstreamHeaders = h
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	hs := newStubHealth(map[string]bool{"s-primary": true})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{Name: "s", PathPrefix: "/", PrimaryURL: srv.URL}})

	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set("X-API-Key", "gw_tenant_secret")
	req.Header.Set("Authorization", "Bearer gw_tenant_secret")
	req.Header.Set("X-Custom-Keep", "must-survive")
	res := httptest.NewRecorder()
	fp.ServeHTTP(res, req)

	if res.Code != http.StatusOK {
		t.Fatalf("status = %d", res.Code)
	}

	leaked := []string{}
	for k := range upstreamHeaders {
		kl := strings.ToLower(k)
		if kl == "x-api-key" || kl == "authorization" {
			leaked = append(leaked, kl)
		}
	}
	if len(leaked) > 0 {
		t.Fatalf("credentials leaked upstream: %v", leaked)
	}
	if upstreamHeaders["X-Custom-Keep"] != "must-survive" {
		t.Errorf("unrelated headers must pass through untouched")
	}
	if upstreamHeaders["X-Request-Id"] == "" {
		t.Error("request id must still be propagated")
	}
}

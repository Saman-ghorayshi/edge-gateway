package problem

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestWriteRendersRFC7807Body(t *testing.T) {
	p := RateLimited(7).WithRequestID("req-123")
	r := httptest.NewRequest(http.MethodGet, "/api/v1/things", nil)
	r.Header.Set("X-Request-ID", "req-123")
	w := httptest.NewRecorder()

	Write(w, r, p)

	res := w.Result()
	if res.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want %d", res.StatusCode, http.StatusTooManyRequests)
	}
	if ct := res.Header.Get("Content-Type"); ct != ContentType {
		t.Fatalf("content-type = %q, want %q", ct, ContentType)
	}
	if ra := res.Header.Get("Retry-After"); ra == "" {
		t.Fatal("Retry-After header missing on 429")
	}

	var got Problem
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("body is not valid JSON: %v\nbody: %s", err, w.Body.String())
	}
	if got.Status != http.StatusTooManyRequests {
		t.Errorf("body status = %d, want %d", got.Status, http.StatusTooManyRequests)
	}
	if got.Type != typeBase+"rate-limited" {
		t.Errorf("body type = %q, want %q", got.Type, typeBase+"rate-limited")
	}
	if got.RequestID != "req-123" {
		t.Errorf("request_id = %q, want %q", got.RequestID, "req-123")
	}
	if got.Instance != "/api/v1/things" {
		t.Errorf("instance = %q, want %q", got.Instance, "/api/v1/things")
	}
	if got.RetryAfter != 7 {
		t.Errorf("retry_after = %d, want 7", got.RetryAfter)
	}
}

func TestWriteTimeoutProblem(t *testing.T) {
	p := UpstreamTimeout("30s")
	w := httptest.NewRecorder()
	Write(w, httptest.NewRequest(http.MethodGet, "/", nil), p)

	if w.Code != http.StatusGatewayTimeout {
		t.Fatalf("status = %d, want %d", w.Code, http.StatusGatewayTimeout)
	}
	var got Problem
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("invalid JSON: %v", err)
	}
	if got.Detail == "" {
		t.Error("detail should mention the timeout budget")
	}
}

func TestConstructorStatuses(t *testing.T) {
	cases := []struct {
		p    Problem
		want int
	}{
		{Unauthorized(""), http.StatusUnauthorized},
		{Forbidden(""), http.StatusForbidden},
		{NotFound("/x"), http.StatusNotFound},
		{MethodNotAllowed("PATCH"), http.StatusMethodNotAllowed},
		{PayloadTooLarge(1 << 20), http.StatusRequestEntityTooLarge},
		{BadGateway("conn refused"), http.StatusBadGateway},
		{NoHealthyUpstream("/x"), http.StatusServiceUnavailable},
		{LimiterUnavailable("redis down"), http.StatusServiceUnavailable},
		{Internal("boom"), http.StatusInternalServerError},
	}
	for _, tc := range cases {
		if tc.p.Status != tc.want {
			t.Errorf("status = %d, want %d (type %s)", tc.p.Status, tc.want, tc.p.Type)
		}
		if tc.p.Title == "" {
			t.Errorf("title must never be empty (type %s)", tc.p.Type)
		}
	}
}

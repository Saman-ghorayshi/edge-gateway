package middleware

import (
	"bufio"
	"net"
	"net/http"
	"time"

	"github.com/Saman-ghorayshi/edge-gateway/internal/metrics"
)

// AccessLog publishes one Entry per request to the asynchronous metrics
// sink and records the response status into the hot-path counters.
// Per-route latency histograms are recorded by the proxy itself, which
// is the component that knows the resolved route.
func AccessLog(sink *metrics.Sink, counters *metrics.Counters) Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			start := time.Now()

			rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
			next.ServeHTTP(rec, r)

			counters.ObserveStatus(rec.status)

			if sink != nil {
				sink.Emit(metrics.Entry{
					Time:      start,
					Method:    r.Method,
					Path:      r.URL.Path,
					Status:    rec.status,
					Bytes:     rec.bytes,
					Duration:  time.Since(start),
					RequestID: GetRequestID(r.Context()),
					Tenant:    tenantID(r),
					Route:     rec.Header().Get("X-GW-Route"),
					RemoteIP:  remoteIP(r),
				})
			}
		})
	}
}

// tenantID is a best-effort label: empty when auth has not run.
func tenantID(r *http.Request) string {
	if t := GetTenant(r.Context()); t != nil {
		return t.ID
	}
	return ""
}

func remoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// statusRecorder captures status code and written bytes while preserving
// the Flusher behavior the streaming proxy relies on.
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (s *statusRecorder) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

func (s *statusRecorder) Write(b []byte) (int, error) {
	n, err := s.ResponseWriter.Write(b)
	s.bytes += int64(n)
	return n, err
}

func (s *statusRecorder) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (s *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := s.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	return hj.Hijack()
}

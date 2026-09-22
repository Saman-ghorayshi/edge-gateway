package middleware

import (
	"log/slog"
	"net/http"
	"runtime/debug"

	"github.com/Saman-ghorayshi/edge-gateway/internal/problem"
)

// Recovery converts panics into RFC 7807 500 responses instead of torn
// connections. http.ErrAbortHandler is deliberately re-panicked: it is
// net/http's own control-flow signal (client disconnected mid-response)
// and must reach the server's recovery path.
func Recovery(logger *slog.Logger) Middleware {
	if logger == nil {
		logger = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func() {
				rec := recover()
				if rec == nil {
					return
				}
				if rec == http.ErrAbortHandler {
					panic(rec)
				}
				logger.Error("panic recovered",
					"panic", rec,
					"method", r.Method,
					"path", r.URL.Path,
					"request_id", GetRequestID(r.Context()),
					"stack", string(debug.Stack()))
				// If the response already started, writing a problem body
				// would corrupt the stream; net/http closes the connection.
				problem.Write(w, r, problem.Internal("the gateway hit an unexpected internal error"))
			}()
			next.ServeHTTP(w, r)
		})
	}
}

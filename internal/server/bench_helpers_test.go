package server

import (
	"io"
	"net/http"

	"github.com/Saman-ghorayshi/edge-gateway/internal/transport"
)

// benchHTTPTransport mirrors the gateway's outbound tuning so the client
// is never the bottleneck: same aggressive keep-alives, same per-host
// idle pool.
func transportTuned() *http.Transport {
	return transport.New(transport.Defaults())
}

func drainResp(resp *http.Response) {
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
}

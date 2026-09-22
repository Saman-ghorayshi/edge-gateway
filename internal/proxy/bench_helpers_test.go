package proxy

import (
	"io"
	"net"
	"net/http"

	"github.com/Saman-ghorayshi/edge-gateway/internal/transport"
)

// benchClientTransport mirrors the gateway's own outbound tuning so the
// benchmark client is not the bottleneck: same dial keep-alives, same
// large per-host idle pool.
func benchClientTransport() *http.Transport {
	return benchTransportSingleton
}

var benchTransportSingleton = transport.New(transport.Defaults())

func drain(resp *http.Response) {
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
}

// newDeadListener returns a guaranteed-closed listener address, used to
// fabricate connection-refused failures.
func newDeadListener() (net.Listener, error) {
	return net.Listen("tcp", "127.0.0.1:0")
}

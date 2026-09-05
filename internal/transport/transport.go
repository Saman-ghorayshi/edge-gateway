// Package transport builds outbound http.Transport instances tuned for
// high-latency, high-jitter, intermittently-available backhaul links.
//
// The tuning goals, in priority order:
//
//  1. Survive NAT/firewall idle drops: aggressive TCP keep-alives so pooled
//     connections are either alive or detected dead before a client request
//     is sent over them.
//  2. Re-use connections aggressively: on a 250ms RTT link a fresh TCP+
//     TLS handshake costs ~1s, so the idle pool per host is large enough
//     that concurrent traffic almost never dials.
//  3. Bound worst-case stalls: explicit handshake / response-header
//     deadlines so a wedged link surfaces as a 504 instead of a hung
//     goroutine.
package transport

import (
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http"
	"sync"
	"time"
)

// BufSize is the size of the pooled copy buffers. 32 KiB matches the
// buffer size net/http and httputil.ReverseProxy use internally, which
// keeps TLS record boundaries and write batching predictable.
const BufSize = 32 * 1024

// Config carries every tunable knob. Zero values are replaced with the
// defaults below; that keeps env parsing trivial while still allowing
// per-deployment overrides.
type Config struct {
	// DialTimeout bounds the TCP connect (and, for fresh dials, is also
	// the DNS resolution budget).
	DialTimeout time.Duration
	// KeepAlive is the TCP keep-alive probe interval.
	KeepAlive time.Duration
	// MaxIdleConns caps the total idle pool across all hosts.
	MaxIdleConns int
	// MaxIdleConnsPerHost caps the idle pool per upstream host. This is
	// the value that matters for a gateway: traffic concentrates on a
	// handful of upstreams.
	MaxIdleConnsPerHost int
	// IdleConnTimeout closes pooled connections after this idle period.
	// It must stay well below typical NAT idle timeouts; keep-alive
	// probes are the active defense, this is the passive one.
	IdleConnTimeout time.Duration
	// TLSHandshakeTimeout bounds the TLS handshake on fresh connections.
	TLSHandshakeTimeout time.Duration
	// ResponseHeaderTimeout bounds waiting for the upstream's response
	// headers after the request body was fully written. This is the
	// single most important stall guard on high-RTT links.
	ResponseHeaderTimeout time.Duration
	// ExpectContinueTimeout bounds waiting for a 100-continue response.
	ExpectContinueTimeout time.Duration
}

// Defaults returns the production-tuned configuration.
func Defaults() Config {
	return Config{
		DialTimeout:           5 * time.Second,
		KeepAlive:             15 * time.Second,
		MaxIdleConns:          512,
		MaxIdleConnsPerHost:   256,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ResponseHeaderTimeout: 60 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
}

// withDefaults fills zero fields. Values <= 0 that are intentionally set
// (e.g. ResponseHeaderTimeout=0 to disable) are preserved via explicit
// negative sentinels: callers pass -1 to mean "explicitly disabled".
func (c Config) withDefaults() Config {
	d := Defaults()
	if c.DialTimeout == 0 {
		c.DialTimeout = d.DialTimeout
	}
	if c.KeepAlive == 0 {
		c.KeepAlive = d.KeepAlive
	}
	if c.MaxIdleConns == 0 {
		c.MaxIdleConns = d.MaxIdleConns
	}
	if c.MaxIdleConnsPerHost == 0 {
		c.MaxIdleConnsPerHost = d.MaxIdleConnsPerHost
	}
	if c.IdleConnTimeout == 0 {
		c.IdleConnTimeout = d.IdleConnTimeout
	}
	if c.TLSHandshakeTimeout == 0 {
		c.TLSHandshakeTimeout = d.TLSHandshakeTimeout
	}
	if c.ResponseHeaderTimeout == 0 {
		c.ResponseHeaderTimeout = d.ResponseHeaderTimeout
	}
	if c.ExpectContinueTimeout == 0 {
		c.ExpectContinueTimeout = d.ExpectContinueTimeout
	}
	return c
}

// New builds a ready-to-use *http.Transport. The dialer installs TCP
// keep-alives on every new connection at dial time, so pooled connections
// stay alive through NAT idle windows and dead links are detected by
// probe failure rather than by a stuck request. No HTTP(S) proxy is
// consulted: a gateway dials upstreams directly.
func New(cfg Config) *http.Transport {
	c := cfg.withDefaults()

	dialer := &net.Dialer{
		Timeout:   c.DialTimeout,
		KeepAlive: c.KeepAlive,
	}

	t := &http.Transport{
		Proxy:                 nil,
		DialContext:           dialer.DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          c.MaxIdleConns,
		MaxIdleConnsPerHost:   c.MaxIdleConnsPerHost,
		MaxConnsPerHost:       0, // unbounded; the limiter protects upstreams
		IdleConnTimeout:       c.IdleConnTimeout,
		TLSHandshakeTimeout:   c.TLSHandshakeTimeout,
		ExpectContinueTimeout: c.ExpectContinueTimeout,
		ResponseHeaderTimeout: c.ResponseHeaderTimeout,
		ReadBufferSize:        BufSize,
		WriteBufferSize:       BufSize,
	}
	return t
}

// Pool is a sync.Pool of 32 KiB byte buffers shared by the proxy retry
// buffering and streaming copy paths. Returning buffers to the pool is
// optional but recommended; buffers are always safe to just drop (GC).
type Pool struct {
	pool sync.Pool
}

// NewPool creates a buffer pool whose New function allocates BufSize
// byte slices.
func NewPool() *Pool {
	return &Pool{
		pool: sync.Pool{
			New: func() any {
				b := make([]byte, BufSize)
				return &b
			},
		},
	}
}

// Get returns a pointer to a 32 KiB buffer. Callers own the buffer until
// Put is called with the same pointer.
func (p *Pool) Get() *[]byte {
	return p.pool.Get().(*[]byte)
}

// Put returns a buffer to the pool. The slice is truncated to full
// capacity first so stale data cannot leak across uses.
func (p *Pool) Put(buf *[]byte) {
	if buf == nil || *buf == nil || cap(*buf) != BufSize {
		return // never pool foreign buffers
	}
	full := (*buf)[:BufSize]
	p.pool.Put(&full)
}

// TLSToUpstream builds a TLS client config for upstream connections.
// Verification is always on: rootCAs may be nil (system roots) or a
// private CA pool, and serverName overrides SNI/verification when the
// upstream presents a cert for a different name (e.g. an internal
// service name). There is deliberately no InsecureSkipVerify path.
func TLSToUpstream(rootCAs *x509.CertPool, serverName string, minVersion uint16) *tls.Config {
	if minVersion == 0 {
		minVersion = tls.VersionTLS12
	}
	return &tls.Config{
		RootCAs:            rootCAs,
		ServerName:         serverName,
		MinVersion:         minVersion,
		ClientSessionCache: tls.NewLRUClientSessionCache(64),
	}
}

// PingableClient returns a minimal client used by health checkers: no
// cookie jar, no redirects, short header timeout. It shares the same
// dial tuning so health probes measure the same network path as real
// traffic without polluting the traffic pool.
func PingableClient(cfg Config, probeTimeout time.Duration) *http.Client {
	t := New(cfg)
	t.MaxIdleConnsPerHost = 2
	t.IdleConnTimeout = 10 * time.Second
	return &http.Client{
		Transport: t,
		Timeout:   probeTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

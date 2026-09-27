// Package server assembles the gateway: it wires configuration, the
// config registry, Redis limiters, health checking, the failover proxy
// and the middleware pipeline into one http.Handler, then runs the HTTP
// and TLS listeners with graceful shutdown.
package server

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/redis/go-redis/v9"

	"github.com/Saman-ghorayshi/edge-gateway/internal/config"
	"github.com/Saman-ghorayshi/edge-gateway/internal/health"
	"github.com/Saman-ghorayshi/edge-gateway/internal/limiter"
	"github.com/Saman-ghorayshi/edge-gateway/internal/metrics"
	"github.com/Saman-ghorayshi/edge-gateway/internal/middleware"
	"github.com/Saman-ghorayshi/edge-gateway/internal/proxy"
	"github.com/Saman-ghorayshi/edge-gateway/internal/store"
	"github.com/Saman-ghorayshi/edge-gateway/internal/transport"
)

// Server owns every long-lived component of the gateway process.
type Server struct {
	cfg    *config.Config
	logger *slog.Logger

	redis    redis.UniversalClient
	pg       *store.Postgres // nil in static-config mode
	registry *store.Registry

	counters *metrics.Counters
	sink     *metrics.Sink

	checkerMu sync.Mutex
	checker   *health.Checker

	fp *proxy.FailoverProxy

	httpSrv *http.Server
	tlsSrv  *http.Server
}

// New wires every component. Redis is allowed to be down at boot (edge
// reality): the limiter then fails open until it returns. Postgres is
// attempted with retries; when it cannot be reached the gateway falls
// back to the static/demo configuration instead of refusing to start.
func New(cfg *config.Config, logger *slog.Logger) (*Server, error) {
	if cfg == nil {
		return nil, fmt.Errorf("server: nil config")
	}
	if logger == nil {
		logger = slog.Default()
	}

	s := &Server{cfg: cfg, logger: logger, counters: &metrics.Counters{
		Histograms: metrics.NewHistogramRegistry(),
	}}

	// --- Redis ----------------------------------------------------------
	rdb := redis.NewClient(&redis.Options{
		Addr:         cfg.RedisAddr,
		Password:     cfg.RedisPassword,
		DB:           cfg.RedisDB,
		DialTimeout:  3 * time.Second,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
		PoolSize:     64,
		MaxRetries:   2,
	})
	s.redis = rdb
	if err := s.waitForRedis(); err != nil {
		logger.Warn("redis unreachable at boot; limiter will fail open until it recovers",
			"addr", cfg.RedisAddr, "error", err)
	}

	// --- Configuration source --------------------------------------------
	var src store.Source
	if cfg.PostgresDSN != "" {
		pg, err := store.ConnectPostgres(context.Background(), cfg.PostgresDSN, 8, logger)
		if err != nil {
			logger.Warn("postgres unreachable; falling back to static configuration",
				"error", err)
			src = staticSource(cfg)
		} else {
			s.pg = pg
			src = pg
		}
	} else {
		logger.Info("no POSTGRES_DSN configured; using static configuration")
		src = staticSource(cfg)
	}

	registry, err := store.NewRegistry(context.Background(), src, cfg.ConfigRefresh, logger)
	if err != nil {
		return nil, fmt.Errorf("server: registry: %w", err)
	}
	s.registry = registry

	// --- Health checking (before the proxy: the proxy consumes it) -----
	checker, err := health.New(health.Config{
		Interval:      cfg.HealthInterval,
		Timeout:       cfg.HealthTimeout,
		Path:          cfg.HealthPath,
		FailThreshold: cfg.HealthFails,
		PassThreshold: cfg.HealthPasses,
	}, targetSpecs(registry.Snapshot().Routes), logger)
	if err != nil {
		return nil, fmt.Errorf("server: health checker: %w", err)
	}
	s.checker = checker

	// --- Failover proxy --------------------------------------------------
	upstreamCAs, err := loadCAPEPool(cfg.UpstreamCAFile)
	if err != nil {
		return nil, err
	}
	fp, err := proxy.New(proxy.Config{
		RequestTimeout: cfg.RequestTimeout,
		BodyRetryLimit: cfg.BodyRetryLimit,
		Transport: transport.Config{
			DialTimeout:           cfg.DialTimeout,
			KeepAlive:             cfg.KeepAlive,
			MaxIdleConns:          cfg.MaxIdleConns,
			MaxIdleConnsPerHost:   cfg.MaxIdleConnsPerHost,
			IdleConnTimeout:       cfg.IdleConnTimeout,
			TLSHandshakeTimeout:   cfg.TLSHandshakeTimeout,
			ResponseHeaderTimeout: cfg.ResponseHeaderTimeout,
			ExpectContinueTimeout: cfg.ExpectContinueTimeout,
		},
		UpstreamCAs: upstreamCAs,
	}, checker, s.counters, logger)
	if err != nil {
		return nil, fmt.Errorf("server: proxy: %w", err)
	}
	s.fp = fp
	fp.SetRoutes(registry.Snapshot().Routes)

	// --- Metrics pipeline -----------------------------------------------
	s.sink, err = metrics.NewSink(cfg.MetricsBuffer, cfg.MetricsWorkers, logger)
	if err != nil {
		return nil, fmt.Errorf("server: metrics sink: %w", err)
	}

	return s, nil
}

// staticSource builds the no-database configuration: one demo tenant and
// one default route from the environment.
func staticSource(cfg *config.Config) store.Source {
	tenants, routes := store.DefaultDemoConfig(
		cfg.DemoAPIKey, cfg.UpstreamPrimary, cfg.UpstreamBackup, cfg.RequestTimeout)
	return store.NewStaticSource(tenants, routes)
}

// targetSpecs derives health-check targets from the route table. Target
// names follow the "<route>-primary" / "<route>-backup" convention that
// the proxy's HealthSink contract uses.
func targetSpecs(routes []proxy.Route) []health.TargetSpec {
	seen := map[string]bool{}
	var specs []health.TargetSpec
	for _, rt := range routes {
		for _, t := range rt.Targets() {
			if seen[t.Name] {
				continue
			}
			seen[t.Name] = true
			specs = append(specs, health.TargetSpec{Name: t.Name, BaseURL: t.URL})
		}
	}
	return specs
}

// loadCAPEPool reads a PEM CA bundle, if configured.
func loadCAPEPool(path string) (*x509.CertPool, error) {
	if path == "" {
		return nil, nil
	}
	pem, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("server: read upstream CA file: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("server: no certificates found in %s", path)
	}
	return pool, nil
}

// waitForRedis polls Redis briefly at boot so the log records reality.
func (s *Server) waitForRedis() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.redis.Ping(ctx).Err(); err != nil {
		return err
	}
	s.logger.Info("redis connected", "addr", s.cfg.RedisAddr)
	return nil
}

// healthChecker returns the current checker under the swap mutex.
func (s *Server) healthChecker() *health.Checker {
	s.checkerMu.Lock()
	defer s.checkerMu.Unlock()
	return s.checker
}

// applySnapshot pushes a configuration snapshot into the live components:
// the proxy route table always, and the health checker whenever the set
// of upstream targets changed. Called from the registry's refresh
// goroutine, so it must stay fast (checker construction does no I/O).
func (s *Server) applySnapshot(snap *store.Snapshot) {
	s.fp.SetRoutes(snap.Routes)

	if s.healthChecker().SameTargets(targetSpecs(snap.Routes)) {
		return
	}
	newChk, err := health.New(health.Config{
		Interval:      s.cfg.HealthInterval,
		Timeout:       s.cfg.HealthTimeout,
		Path:          s.cfg.HealthPath,
		FailThreshold: s.cfg.HealthFails,
		PassThreshold: s.cfg.HealthPasses,
	}, targetSpecs(snap.Routes), s.logger)
	if err != nil {
		s.logger.Warn("server: health checker rebuild failed, keeping previous",
			"error", err)
		return
	}
	newChk.Start()

	s.checkerMu.Lock()
	old := s.checker
	s.checker = newChk
	s.checkerMu.Unlock()

	if old != nil {
		old.Stop()
	}
	s.logger.Info("server: configuration applied",
		"routes", len(snap.Routes), "targets", len(targetSpecs(snap.Routes)))
}

// Handler builds the full request pipeline plus the operational endpoints.
func (s *Server) Handler() http.Handler {
	r := chi.NewRouter()

	r.Get("/healthz", func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	r.Get("/readyz", s.handleReady)
	r.Get("/metrics", s.counters.Handler(s.sink).ServeHTTP)

	// The gateway chain. Chain() treats the first middleware as outermost:
	// requests flow RequestID → Recovery → SecureHeaders → AccessLog →
	// Auth → RateLimit → failover proxy.
	gateway := middleware.Chain(
		s.fp,
		middleware.RequestID,
		middleware.Recovery(s.logger),
		middleware.SecureHeaders(s.cfg.TLSEnabled()),
		middleware.AccessLog(s.sink, s.counters),
		middleware.Auth(s.registry, s.counters, s.logger),
		middleware.RateLimit(s.bucketLimiter(), s.windowLimiter(), s.rateLimitConfig(), s.counters, s.logger),
	)
	r.Handle("/*", gateway)

	return r
}

func (s *Server) bucketLimiter() middleware.TokenBucketLimiter {
	bl, err := limiter.NewTokenBucket(s.redis, "gateway:rl:tb:")
	if err != nil {
		// Constructed from constants; unreachable in practice, but the
		// contract must hold.
		panic(fmt.Sprintf("server: token bucket limiter: %v", err))
	}
	return bl
}

func (s *Server) windowLimiter() middleware.SlidingWindowLimiter {
	if s.cfg.PerIPLimit <= 0 || s.cfg.PerIPWindow <= 0 {
		return nil
	}
	sw, err := limiter.NewSlidingWindow(s.redis, "gateway:rl:sw:")
	if err != nil {
		panic(fmt.Sprintf("server: sliding window limiter: %v", err))
	}
	return sw
}

func (s *Server) rateLimitConfig() middleware.RateLimitConfig {
	return middleware.RateLimitConfig{
		FailOpen:    s.cfg.RateFailOpen,
		PerIPLimit:  s.cfg.PerIPLimit,
		PerIPWindow: s.cfg.PerIPWindow,
	}
}

// handleReady aggregates dependency health into one verdict.
func (s *Server) handleReady(w http.ResponseWriter, req *http.Request) {
	type dep struct {
		Name   string `json:"name"`
		Ok     bool   `json:"ok"`
		Detail string `json:"detail,omitempty"`
	}
	deps := make([]dep, 0, 4)
	ready := true

	// Redis: the limiter backend. Down means degraded (fail-open), not dead.
	rctx, rcancel := context.WithTimeout(req.Context(), 3*time.Second)
	err := s.redis.Ping(rctx).Err()
	rcancel()
	deps = append(deps, dep{Name: "redis", Ok: err == nil, Detail: errString(err)})
	if err != nil && !s.cfg.RateFailOpen {
		ready = false
	}

	// Postgres: config source. A stale registry is acceptable; a fresh
	// boot without PG in static mode has no PG dependency at all.
	if s.pg != nil {
		pctx, pcancel := context.WithTimeout(req.Context(), 3*time.Second)
		err = s.pg.Ping(pctx)
		pcancel()
		deps = append(deps, dep{Name: "postgres", Ok: err == nil, Detail: errString(err)})
		if err != nil {
			ready = false
		}
	}

	// Route table must exist.
	routes := s.registry.Snapshot().Routes
	if len(routes) == 0 {
		deps = append(deps, dep{Name: "routes", Ok: false, Detail: "route table is empty"})
		ready = false
	} else {
		deps = append(deps, dep{Name: "routes", Ok: true, Detail: fmt.Sprintf("%d routes", len(routes))})
	}

	// At least one healthy upstream target.
	names := targetNames(routes)
	alive := s.healthChecker().AliveCount(names)
	if len(names) > 0 && alive == 0 {
		deps = append(deps, dep{Name: "upstreams", Ok: false, Detail: "no healthy upstream"})
		ready = false
	} else {
		deps = append(deps, dep{Name: "upstreams", Ok: true,
			Detail: fmt.Sprintf("%d/%d healthy", alive, len(names))})
	}

	w.Header().Set("Content-Type", "application/json")
	if !ready {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	writeJSON(w, map[string]any{"status": readyStatus(ready), "dependencies": deps})
}

func readyStatus(ok bool) string {
	if ok {
		return "ready"
	}
	return "degraded"
}

// writeJSON renders a small JSON document with explicit error handling.
func writeJSON(w http.ResponseWriter, v any) {
	body, err := json.Marshal(v)
	if err != nil {
		// Marshaling a map of strings/bools cannot fail in practice; the
		// fallback keeps the endpoint's response contract intact.
		body = []byte(`{"status":"error","error":"encoding"}`)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	_, _ = w.Write(body)
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func targetNames(routes []proxy.Route) []string {
	var names []string
	for _, rt := range routes {
		for _, t := range rt.Targets() {
			names = append(names, t.Name)
		}
	}
	return names
}

// Run starts the listeners, background loops, and blocks until ctx is
// canceled (SIGINT/SIGTERM), then shuts everything down gracefully.
func (s *Server) Run(ctx context.Context) error {
	s.registry.OnChange(s.applySnapshot)
	s.registry.StartRefresh(ctx)
	s.sink.Start()
	s.healthChecker().Start()
	defer func() {
		s.healthChecker().Stop()
		s.sink.Stop()
		s.fp.Stop()
	}()

	handler := s.Handler()
	s.httpSrv = &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second, // slowloris guard
		ReadTimeout:       60 * time.Second,
		WriteTimeout:      0, // streaming responses own their lifetime; the request ctx is the deadline
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 16,
	}

	httpLn, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("server: listen %s: %w", s.cfg.ListenAddr, err)
	}

	errCh := make(chan error, 2)
	go func() {
		s.logger.Info("http listener started", "addr", s.cfg.ListenAddr)
		if err := s.httpSrv.Serve(httpLn); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	if s.cfg.TLSEnabled() {
		tlsCfg, err := s.buildTLSConfig()
		if err != nil {
			return err
		}
		s.tlsSrv = &http.Server{
			Handler:           handler,
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       60 * time.Second,
			WriteTimeout:      0,
			IdleTimeout:       120 * time.Second,
			MaxHeaderBytes:    1 << 16,
			TLSConfig:         tlsCfg,
		}
		tlsLn, err := net.Listen("tcp", s.cfg.TLSListenAddr)
		if err != nil {
			return fmt.Errorf("server: listen %s: %w", s.cfg.TLSListenAddr, err)
		}
		go func() {
			s.logger.Info("tls listener started",
				"addr", s.cfg.TLSListenAddr, "min_version", "TLS1.3", "mtls", string(s.cfg.MTLS))
			if err := s.tlsSrv.ServeTLS(tlsLn, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
				errCh <- err
			}
		}()
	}

	select {
	case <-ctx.Done():
		s.logger.Info("shutdown signal received; draining connections")
	case err := <-errCh:
		return err
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), s.cfg.ShutdownTimeout)
	defer cancel()
	if err := s.httpSrv.Shutdown(shutdownCtx); err != nil {
		s.logger.Warn("http shutdown incomplete", "error", err)
	}
	if s.tlsSrv != nil {
		if err := s.tlsSrv.Shutdown(shutdownCtx); err != nil {
			s.logger.Warn("tls shutdown incomplete", "error", err)
		}
	}

	if s.redis != nil {
		if err := s.redis.Close(); err != nil {
			s.logger.Warn("redis close", "error", err)
		}
	}
	if s.pg != nil {
		s.pg.Close()
	}
	s.logger.Info("gateway stopped")
	return nil
}

// buildTLSConfig returns a TLS 1.3-only server configuration with the
// configured mTLS mode. TLS 1.3's ECDHE key exchange gives every session
// perfect forward secrecy; AES-256-GCM and ChaCha20-Poly1305 are the only
// two bulk ciphers the version defines. Client identity rides on the same
// handshake when mTLS is enabled: the client cert's SHA-256 fingerprint
// binds the connection to a tenant.
func (s *Server) buildTLSConfig() (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(s.cfg.TLSCert, s.cfg.TLSKey)
	if err != nil {
		return nil, fmt.Errorf("server: load TLS keypair: %w", err)
	}

	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
	}

	switch s.cfg.MTLS {
	case config.MTLSRequired:
		cfg.ClientAuth = tls.RequireAndVerifyClientCert
	case config.MTLSOptional:
		cfg.ClientAuth = tls.VerifyClientCertIfGiven
	default:
		cfg.ClientAuth = tls.NoClientCert
	}

	if s.cfg.ClientCAFile != "" && s.cfg.MTLS != config.MTLSNone {
		pool, err := loadCAPEPool(s.cfg.ClientCAFile)
		if err != nil {
			return nil, fmt.Errorf("server: client CA: %w", err)
		}
		cfg.ClientCAs = pool
	}
	return cfg, nil
}

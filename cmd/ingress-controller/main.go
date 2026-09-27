// Command ingress-controller runs edge-gateway as a minimal Kubernetes
// ingress controller: it watches Ingress and Endpoints resources over
// the raw API (no client-go) and programs the failover proxy with one
// route per Prefix path; the primary/backup targets come from ready
// endpoint addresses. In-cluster traffic is served without tenant auth
// by design.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/Saman-ghorayshi/edge-gateway/internal/ingress"
	"github.com/Saman-ghorayshi/edge-gateway/internal/proxy"
)

func main() {
	var (
		listen   = flag.String("listen", ":8080", "HTTP listen address")
		apiURL   = flag.String("api", "", "API server URL; empty = in-cluster config")
		token    = flag.String("token", "", "bearer token when -api is set")
		ingClass = flag.String("ingress-class", "edge-gateway", "serve only ingresses of this class (empty spec class is also served)")
	)
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	var client *ingress.Client
	var err error
	if *apiURL == "" {
		client, err = ingress.InClusterConfig(logger)
		if err != nil {
			logger.Error("in-cluster config unavailable (run inside a pod, or pass -api)", "error", err)
			os.Exit(1)
		}
	} else {
		client, err = ingress.NewClient(*apiURL, *token, nil, logger)
		if err != nil {
			logger.Error("api client", "error", err)
			os.Exit(1)
		}
	}

	fp, err := ingress.NewProxy(proxy.Defaults(), logger)
	if err != nil {
		logger.Error("proxy", "error", err)
		os.Exit(1)
	}

	ctl, err := ingress.New(client, fp, logger)
	if err != nil {
		logger.Error("controller", "error", err)
		os.Exit(1)
	}
	ctl.SetIngressClass(*ingClass)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() { _ = ctl.Run(ctx) }()

	srv := &http.Server{
		Addr:              *listen,
		Handler:           ctl.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       120 * time.Second,
	}
	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	logger.Info("ingress controller listening", "addr", *listen)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		fmt.Fprintf(os.Stderr, "ingress-controller: %v\n", err)
		os.Exit(1)
	}
}

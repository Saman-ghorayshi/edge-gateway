// Command mockupstream is a controllable stand-in for a real backend:
// it simulates latency, random failures, and chunked streaming so the
// gateway's failover, timeout and streaming behavior can be exercised
// end to end in Docker Compose. Every response carries X-Upstream-Name
// so it is always visible which instance served a request.
package main

import (
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"strconv"
	"strings"
	"time"
)

func main() {
	var (
		addr     = flag.String("addr", ":9001", "listen address")
		name     = flag.String("name", "primary", "instance name advertised in X-Upstream-Name")
		latency  = flag.Duration("latency", 0, "artificial response delay (e.g. 80ms, 250ms)")
		failRate = flag.Float64("fail-rate", 0.0, "probability [0..1] of responding 503")
		probe    = flag.String("probe", "", "health-probe mode: GET this URL, exit 0 on 2xx, 1 otherwise")
	)
	flag.Parse()

	// Container healthcheck mode: distroless has no shell or curl, so the
	// binary probes itself.
	if *probe != "" {
		client := &http.Client{Timeout: 3 * time.Second}
		resp, err := client.Get(*probe)
		if err != nil {
			log.Fatalf("probe %s: %v", *probe, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode > 299 {
			log.Fatalf("probe %s: status %d", *probe, resp.StatusCode)
		}
		return
	}

	if *failRate < 0 || *failRate > 1 {
		log.Fatalf("fail-rate must be within [0,1], got %v", *failRate)
	}

	mux := http.NewServeMux()

	// /healthz — active health check target. Fails only on real failures:
	// health probes must not roll the fail-rate dice, or a healthy
	// upstream could be ejected by chance.
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Upstream-Name", *name)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})

	// /echo — reflects method, path, headers and body back as JSON.
	mux.HandleFunc("/echo", func(w http.ResponseWriter, r *http.Request) {
		if !applyLatencyAndFail(w, r, *latency, *failRate) {
			return
		}
		body, err := readAll(r)
		if err != nil {
			http.Error(w, "read body: "+err.Error(), http.StatusBadRequest)
			return
		}
		var sb strings.Builder
		sb.WriteString("{")
		fmt.Fprintf(&sb, `"upstream":%q,`, *name)
		fmt.Fprintf(&sb, `"method":%q,`, r.Method)
		fmt.Fprintf(&sb, `"path":%q,`, r.URL.Path)
		sb.WriteString(`"headers":{`)
		first := true
		for k, vs := range r.Header {
			if !first {
				sb.WriteString(",")
			}
			first = false
			fmt.Fprintf(&sb, "%q:%q", k, strings.Join(vs, ", "))
		}
		sb.WriteString("},")
		fmt.Fprintf(&sb, `"body":%q`, string(body))
		sb.WriteString("}")

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(sb.String()))
	})

	// /data — chunked stream of N lines with a per-chunk delay. Used to
	// verify streaming (no bufferbloat) through the gateway.
	mux.HandleFunc("/data", func(w http.ResponseWriter, r *http.Request) {
		if !applyLatencyAndFail(w, r, *latency, *failRate) {
			return
		}
		chunks, err := strconv.Atoi(r.URL.Query().Get("chunks"))
		if err != nil || chunks < 1 {
			chunks = 5
		}
		if chunks > 10000 {
			chunks = 10000
		}
		delay, err := time.ParseDuration(r.URL.Query().Get("delay"))
		if err != nil || delay < 0 {
			delay = 10 * time.Millisecond
		}

		flusher, ok := w.(http.Flusher)
		w.Header().Set("Content-Type", "text/plain")
		w.Header().Set("X-Upstream-Name", *name)
		w.WriteHeader(http.StatusOK)
		for i := 0; i < chunks; i++ {
			if _, err := fmt.Fprintf(w, "chunk %04d from %s\n", i, *name); err != nil {
				return // client went away
			}
			if ok {
				flusher.Flush()
			}
			select {
			case <-r.Context().Done():
				return
			case <-time.After(delay):
			}
		}
	})

	// /slow — configurable stall, for exercising gateway timeouts.
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		delay, err := time.ParseDuration(r.URL.Query().Get("delay"))
		if err != nil || delay <= 0 {
			delay = 10 * time.Second
		}
		select {
		case <-r.Context().Done():
		case <-time.After(delay):
		}
		w.Header().Set("X-Upstream-Name", *name)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("finally"))
	})

	// Root — trivial index.
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		if !applyLatencyAndFail(w, r, *latency, *failRate) {
			return
		}
		w.Header().Set("X-Upstream-Name", *name)
		w.WriteHeader(http.StatusOK)
		_, _ = fmt.Fprintf(w, "mock upstream %q at %s\n", *name, *addr)
	})

	log.Printf("mock upstream %q listening on %s (latency=%v fail-rate=%.2f)", *name, *addr, *latency, *failRate)
	if err := http.ListenAndServe(*addr, mux); err != nil {
		log.Fatalf("listen: %v", err)
	}
}

// applyLatencyAndFail applies the simulated delay and failure roll.
// Returns false when a failure response was written.
func applyLatencyAndFail(w http.ResponseWriter, r *http.Request, latency time.Duration, failRate float64) bool {
	if latency > 0 {
		select {
		case <-r.Context().Done():
			return false
		case <-time.After(latency):
		}
	}
	if failRate > 0 && rand.Float64() < failRate {
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("simulated upstream failure"))
		return false
	}
	return true
}

func readAll(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}
	return io.ReadAll(r.Body)
}

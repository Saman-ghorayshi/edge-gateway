package proxy

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestWebSocketUpgradePassthrough verifies that upgrade requests travel
// through the failover proxy into raw bidirectional mode: the gateway
// must relay the 101 handshake and then move raw bytes in both
// directions without interpreting them, and must never attempt to
// retry or write an error response onto an upgraded connection.
func TestWebSocketUpgradePassthrough(t *testing.T) {
	var sawUpgrade string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		sawUpgrade = r.Header.Get("Upgrade")
		hj, ok := w.(http.Hijacker)
		if !ok {
			http.Error(w, "no hijack", http.StatusInternalServerError)
			return
		}
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()

		// Complete the 101 handshake manually.
		rw.Writer.WriteString("HTTP/1.1 101 Switching Protocols\r\n" +
			"Upgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		rw.Writer.Flush()

		// Raw echo loop: read lines, echo them back, until the peer stops.
		for {
			line, err := rw.Reader.ReadString('\n')
			if err != nil {
				return
			}
			if _, err := rw.Writer.WriteString("echo:" + line); err != nil {
				return
			}
			rw.Writer.Flush()
		}
	}))
	defer upstream.Close()

	hs := newStubHealth(map[string]bool{"ws-primary": true, "ws-backup": true})
	fp, _ := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{
		Name: "ws", PathPrefix: "/ws",
		PrimaryURL: upstream.URL, BackupURL: upstream.URL,
	}})

	gw := httptest.NewServer(fp)
	defer gw.Close()

	// Raw client: dial the gateway, perform the upgrade by hand, then use
	// the connection as a duplex byte pipe.
	conn, err := net.DialTimeout("tcp", hostPort(gw.URL), 2*time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	defer conn.Close()

	req := "GET /ws/chat HTTP/1.1\r\n" +
		"Host: " + hostPort(gw.URL) + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n" +
		"Sec-WebSocket-Version: 13\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write upgrade request: %v", err)
	}

	br := bufio.NewReader(conn)
	status, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read status: %v", err)
	}
	if !strings.Contains(status, "101") {
		t.Fatalf("status = %q, want 101 Switching Protocols", status)
	}
	// Drain the rest of the handshake response.
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read handshake: %v", err)
		}
		if line == "\r\n" {
			break
		}
	}

	if sawUpgrade != "websocket" {
		t.Errorf("upstream saw Upgrade=%q, want websocket", sawUpgrade)
	}

	// Post-upgrade raw bytes must flow both ways through the gateway.
	for i := 0; i < 5; i++ {
		msg := "frame-\r\n"
		if _, err := conn.Write([]byte(msg)); err != nil {
			t.Fatalf("write frame: %v", err)
		}
		conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		echo, err := br.ReadString('\n')
		if err != nil {
			t.Fatalf("read echo %d: %v", i, err)
		}
		if want := "echo:frame-\r\n"; echo != want {
			t.Fatalf("echo %d = %q, want %q", i, echo, want)
		}
	}
}

// TestWebSocketFailoverBeforeUpgrade verifies that when the primary
// refuses the connection, an upgrade request fails over to the backup
// like any other retryable request (GET, no body).
func TestWebSocketFailoverBeforeUpgrade(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj := w.(http.Hijacker)
		conn, rw, err := hj.Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		rw.Writer.WriteString("HTTP/1.1 101 Switching Protocols\r\n" +
			"Upgrade: websocket\r\nConnection: Upgrade\r\n\r\n")
		rw.Writer.Flush()
		io.Copy(rw.Writer, rw.Reader) // echo everything back
	}))
	defer upstream.Close()

	hs := newStubHealth(map[string]bool{"fws-primary": true, "fws-backup": true})
	fp, obs := mustProxy(t, Defaults(), hs)
	fp.SetRoutes([]Route{{
		Name: "fws", PathPrefix: "/",
		PrimaryURL: deadAddr(t), BackupURL: upstream.URL,
	}})

	gw := httptest.NewServer(fp)
	defer gw.Close()

	conn, err := net.DialTimeout("tcp", hostPort(gw.URL), 2*time.Second)
	if err != nil {
		t.Fatalf("dial gateway: %v", err)
	}
	defer conn.Close()

	req := "GET /ws HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		t.Fatalf("write: %v", err)
	}

	br := bufio.NewReader(conn)
	conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	status, err := br.ReadString('\n')
	if err != nil {
		t.Fatalf("read status: %v", err)
	}
	if !strings.Contains(status, "101") {
		t.Fatalf("status = %q, want 101 via failover", status)
	}

	// The upgraded connection blocks the proxy's attempt loop in raw
	// copy until the client disconnects; success bookkeeping (including
	// the failover counter) lands at close. Close, then wait for it.
	conn.Close()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if obs.failoverCount() == 1 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("failover counter = %d, want 1", obs.failoverCount())
}

func hostPort(url string) string {
	u := url
	u = strings.TrimPrefix(u, "http://")
	u = strings.TrimPrefix(u, "https://")
	return u
}

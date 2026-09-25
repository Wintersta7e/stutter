package audit

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httputil"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// hookHeaderTimeout bounds how long the hook waits for a request's headers.
const hookHeaderTimeout = 30 * time.Second

// containerStart is an Engine API container start, the API version prefix optional.
var containerStart = regexp.MustCompile(`^(?:/v[0-9.]+)?/containers/([^/]+)/start$`)

// startHook serves an Engine API pass-through on a unix socket in front of upstream, the recorder's
// endpoint, calling before with a container's ID ahead of forwarding its start. It returns the
// socket's endpoint, as DOCKER_HOST spells it; it stops when the test ends.
func startHook(t *testing.T, upstream string, before func(id string)) string {
	t.Helper()

	//nolint:usetesting // a unix socket path must stay under 108 bytes, and a test's temp dir is longer.
	dir, err := os.MkdirTemp("", "hk")
	if err != nil {
		t.Fatalf("make the hook's directory: %v", err)
	}

	socket := filepath.Join(dir, "d.sock")

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", socket)
	if err != nil {
		t.Fatalf("listen on %s: %v", socket, err)
	}

	proxy := passThrough(strings.TrimPrefix(upstream, "unix://"))
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m := containerStart.FindStringSubmatch(r.URL.Path)
		if m != nil && r.Method == http.MethodPost && before != nil {
			before(m[1])
		}

		proxy.ServeHTTP(w, r)
	})

	server := &http.Server{Handler: handler, ReadHeaderTimeout: hookHeaderTimeout}
	served := make(chan error, 1)

	go func() { served <- server.Serve(listener) }()

	t.Cleanup(func() {
		_ = server.Close()

		if err := <-served; !errors.Is(err, http.ErrServerClosed) {
			t.Errorf("the hook stopped serving: %v", err)
		}

		_ = os.RemoveAll(dir)
	})

	return "unix://" + socket
}

// passThrough is a reverse proxy to the unix socket at target: responses flushed as they arrive,
// protocol upgrades passed through.
func passThrough(target string) *httputil.ReverseProxy {
	return &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "http"
			pr.Out.URL.Host = "docker"
			pr.Out.Host = "docker"
		},
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, "unix", target)
			},
			DisableCompression: true,
		},
		FlushInterval: -1,
	}
}

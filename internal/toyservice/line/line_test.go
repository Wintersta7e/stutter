package line_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wintersta7e/stutter/internal/toyservice/line"
)

// serve runs a line server on a loopback listener over dir and returns its address and the channel
// its return value arrives on.
func serve(t *testing.T, dir string, opts line.Options) (string, <-chan error) {
	t.Helper()

	var config net.ListenConfig

	ln, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	finished := make(chan struct{})

	go func() {
		defer close(finished)

		done <- line.Serve(ctx, ln, dir, opts)
	}()

	t.Cleanup(func() {
		cancel()
		<-finished
	})

	return ln.Addr().String(), done
}

func TestLineCountsAndPersists(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	addr, _ := serve(t, dir, line.Options{})

	if err := line.Seed(t.Context(), addr, 41); err != nil {
		t.Fatalf("Seed() error = %v", err)
	}

	got, err := line.Incr(t.Context(), addr)
	if err != nil {
		t.Fatalf("Incr() error = %v", err)
	}

	if got != 42 {
		t.Fatalf("Incr() after SEED 41 = %d, want 42", got)
	}

	second, _ := serve(t, dir, line.Options{})

	read, err := line.Get(t.Context(), second)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if read != 42 {
		t.Errorf("a second server over the same directory reads %d, want 42", read)
	}
}

// A seed job runs as soon as compose has started the server, which may listen only later: Seed waits for
// it instead of failing on the first refused dial.
func TestSeedWaitsForAServerStillStarting(t *testing.T) {
	t.Parallel()

	var config net.ListenConfig

	reserved, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	addr := reserved.Addr().String()
	if closeErr := reserved.Close(); closeErr != nil {
		t.Fatalf("close the reserved listener: %v", closeErr)
	}

	dir := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	finished := make(chan struct{})

	go func() {
		defer close(finished)

		ln, listenErr := line.Listen(ctx, addr, line.Options{ListenDelay: 300 * time.Millisecond})
		if listenErr != nil {
			t.Errorf("Listen() error = %v", listenErr)

			return
		}

		if serveErr := line.Serve(ctx, ln, dir, line.Options{}); serveErr != nil {
			t.Errorf("Serve() error = %v", serveErr)
		}
	}()

	t.Cleanup(func() {
		cancel()
		<-finished
	})

	if seedErr := line.Seed(t.Context(), addr, 41); seedErr != nil {
		t.Fatalf("Seed() of a server that listens late: %v", seedErr)
	}

	got, err := line.Get(t.Context(), addr)
	if err != nil {
		t.Fatalf("Get() error = %v", err)
	}

	if got != 41 {
		t.Errorf("Get() after a late SEED 41 = %d, want 41", got)
	}
}

func TestLineWritesAtomically(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	var renames atomic.Int32

	addr, _ := serve(t, dir, line.Options{Rename: func(from, to string) error {
		renames.Add(1)

		return os.Rename(from, to)
	}})

	if _, err := line.Incr(t.Context(), addr); err != nil {
		t.Fatalf("Incr() error = %v", err)
	}

	if n := renames.Load(); n != 1 {
		t.Errorf("an INCR renamed %d times, want 1", n)
	}

	if _, err := os.Stat(filepath.Join(dir, "counter")); err != nil {
		t.Errorf("the counter file is missing: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dir, "counter.tmp")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("counter.tmp is left behind: %v", err)
	}
}

func TestLineKnobsChangeItsLifecycle(t *testing.T) {
	t.Parallel()

	t.Run("listen-delay", func(t *testing.T) {
		t.Parallel()

		const delay = 200 * time.Millisecond

		start := time.Now()

		ln, err := line.Listen(t.Context(), "127.0.0.1:0", line.Options{ListenDelay: delay})
		if err != nil {
			t.Fatalf("Listen() error = %v", err)
		}

		_ = ln.Close()

		if waited := time.Since(start); waited < delay {
			t.Errorf("listening began after %v, want at least %v", waited, delay)
		}
	})

	t.Run("exit-if-seeded", func(t *testing.T) {
		t.Parallel()

		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "counter"), []byte("41\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		_, done := serve(t, dir, line.Options{ExitIfSeeded: true})

		select {
		case err := <-done:
			if err == nil {
				t.Error("Serve() over a seeded directory returned nil, want an error")
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve() over a seeded directory kept serving")
		}
	})

	t.Run("exit-after", func(t *testing.T) {
		t.Parallel()

		addr, done := serve(t, t.TempDir(), line.Options{ExitAfter: 1})

		if got, err := line.Incr(t.Context(), addr); err != nil || got != 1 {
			t.Fatalf("Incr() = %d, %v; want 1, nil", got, err)
		}

		select {
		case err := <-done:
			if err == nil {
				t.Error("Serve() after its one INCR returned nil, want its exit-after stop")
			}
		case <-time.After(5 * time.Second):
			t.Error("Serve() kept serving after its one INCR")
		}
	})
}

func TestProbeDialsOnce(t *testing.T) {
	t.Parallel()

	var config net.ListenConfig

	ln, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = ln.Close() }()

	var accepted atomic.Int32

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}

			accepted.Add(1)

			_ = conn.Close()
		}
	}()

	if err := line.Probe(t.Context(), ln.Addr().String()); err != nil {
		t.Fatalf("Probe() error = %v", err)
	}

	// The accept loop counts after Probe returns; give it the moment it needs.
	deadline := time.Now().Add(2 * time.Second)
	for accepted.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	if n := accepted.Load(); n != 1 {
		t.Errorf("Probe() dialled %d times, want 1", n)
	}

	_ = ln.Close()

	if err := line.Probe(t.Context(), ln.Addr().String()); err == nil {
		t.Error("Probe() of a closed port returned nil, want an error")
	}
}

// TestAHalfClosedIncrGetsItsReply: the half-closing client ends its side once the request is sent and
// still reads the reply. The stand-in server answers only after the client's FIN, so a client that
// never half-closes waits out its deadline.
func TestAHalfClosedIncrGetsItsReply(t *testing.T) {
	t.Parallel()

	var config net.ListenConfig

	ln, err := config.Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	t.Cleanup(func() { _ = ln.Close() })

	requests := make(chan string, 2)

	go func() {
		for {
			conn, acceptErr := ln.Accept()
			if acceptErr != nil {
				return
			}

			request, _ := io.ReadAll(conn) //nolint:errcheck // a reset client sent what it sent.
			requests <- string(request)

			_, _ = conn.Write([]byte("7\n")) //nolint:errcheck // the client may have gone.
			_ = conn.Close()
		}
	}()

	got, err := line.IncrHalfClosed(t.Context(), ln.Addr().String())
	if err != nil || got != 7 || <-requests != "INCR\n" {
		t.Fatalf("IncrHalfClosed() = %d, %v; want 7 after the server read INCR to its end", got, err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()

	if _, err := line.Incr(ctx, ln.Addr().String()); err == nil {
		t.Error("Incr() got a reply the server sends only after a half-close")
	}
}

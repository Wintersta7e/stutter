package relay_test

import (
	"bytes"
	"io"
	"net"
	"net/netip"
	"os"
	"syscall"
	"testing"
	"time"

	"github.com/Wintersta7e/stutter/internal/relay"
)

const (
	// slowFree is when the test frees the upstream's accept queue: after the relay's refusal patience
	// (3 s), so a relay that bounds its whole dial by it has given up. The connect then completes on the
	// kernel's next SYN: measured on loopback, freed at 4 s it connected at 4.09 s, freed at 5.5 s at 7.11 s.
	slowFree = 4 * time.Second
	// slowBound bounds the wait for that connect: past the later of those (7.11 s), short of the
	// retransmission after it (15 s), where a connect that missed every one would land.
	slowBound = 11 * time.Second
)

// TestARelayWaitsOutASlowConnect is the other half of dialling a refusal again: the relay's patience
// bounds only the re-dials after a refusal. A connect that is merely slow, as through a host alias under
// load, keeps the run's own deadline, so an upstream that completes it after the patience is served.
// The upstream's accept queue is full, so the kernel drops the relay's SYNs until the test frees it.
func TestARelayWaitsOutASlowConnect(t *testing.T) {
	t.Parallel()

	host, upstream := fullListener(t)
	port := freePort(t)
	token := mustToken(t)
	spec := relay.Spec{
		Bind:      netip.MustParsePrefix("127.0.0.1/32"),
		Listeners: []relay.Listener{{Upstream: upstream, Port: port}},
		Token:     token,
	}

	run := startRelay(t, spec.Args())
	run.ready(t)

	var dialer net.Dialer

	client, err := dialer.DialContext(t.Context(), "tcp4", netip.AddrPortFrom(localhost, port).String())
	if err != nil {
		t.Fatalf("dial the relay: %v", err)
	}

	t.Cleanup(func() { _ = client.Close() })

	if err = client.SetDeadline(time.Now().Add(slowBound)); err != nil {
		t.Fatalf("bound the client: %v", err)
	}

	time.Sleep(slowFree)

	if err = host.SetDeadline(time.Now().Add(slowBound - slowFree)); err != nil {
		t.Fatalf("bound the upstream's accept: %v", err)
	}

	filler, err := host.Accept()
	if err != nil {
		t.Fatalf("accept the connection that filled the queue: %v", err)
	}

	_ = filler.Close()

	accepted, err := host.Accept()
	if err != nil {
		t.Fatalf("the relay's slow connect never completed: %v; relay stderr: %s", err, run.stderr)
	}

	t.Cleanup(func() { _ = accepted.Close() })
	bound(t, accepted)

	relayed, err := relay.Accept(accepted, token)
	if err != nil || relayed.DestinationPort() != port {
		t.Fatalf("relay.Accept() = %v; want the preamble for port %d", err, port)
	}

	up, down := []byte("u"), make([]byte, 1)

	if _, err = client.Write(up); err == nil {
		_, err = io.ReadFull(relayed, down)
	}

	if err != nil || !bytes.Equal(down, up) {
		t.Errorf("the service's byte reached the host as %q, %v; want %q", down, err, up)
	}
}

// fullListener listens on loopback with an accept queue of one, already taken by a connection nothing
// has accepted: the kernel drops every further SYN until the test accepts that one.
func fullListener(t *testing.T) (*net.TCPListener, netip.AddrPort) {
	t.Helper()

	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatalf("socket: %v", err)
	}

	file := os.NewFile(uintptr(fd), "upstream")
	defer func() { _ = file.Close() }()

	if err = syscall.Bind(fd, &syscall.SockaddrInet4{Addr: localhost.As4()}); err != nil {
		t.Fatalf("bind: %v", err)
	}

	if err = syscall.Listen(fd, 0); err != nil {
		t.Fatalf("listen: %v", err)
	}

	name, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatalf("getsockname: %v", err)
	}

	inet4, isInet4 := name.(*syscall.SockaddrInet4)
	if !isInet4 {
		t.Fatalf("the upstream's address is a %T, want IPv4", name)
	}

	listener, err := net.FileListener(file)
	if err != nil {
		t.Fatalf("listener from the socket: %v", err)
	}

	t.Cleanup(func() { _ = listener.Close() })

	tcp, isTCP := listener.(*net.TCPListener)
	if !isTCP {
		t.Fatalf("the upstream listener is a %T, want a TCP listener", listener)
	}

	address := netip.AddrPortFrom(localhost, uint16(inet4.Port)) //nolint:gosec // a port always fits.

	filler, err := (&net.Dialer{Timeout: ioBound}).DialContext(t.Context(), "tcp4", address.String())
	if err != nil {
		t.Fatalf("fill the upstream's accept queue: %v", err)
	}

	t.Cleanup(func() { _ = filler.Close() })

	return tcp, address
}

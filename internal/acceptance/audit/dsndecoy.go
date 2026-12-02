package audit

import (
	"context"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/Wintersta7e/stutter/internal/dockertest"
)

// DSNDecoy is a Postgres the test reaches only through a TCP listener it owns, which counts every
// connection: a check told to use it must never connect.
type DSNDecoy struct {
	listener    net.Listener
	dsn         string
	sentinel    string
	connections atomic.Int64
	wg          sync.WaitGroup
}

// StartDSNDecoy starts a Postgres holding a sentinel row, and the counting listener in front of it.
func StartDSNDecoy(t *testing.T) *DSNDecoy {
	t.Helper()

	docker := dockertest.Require(t).Docker(t)
	password := "pw" + randomHex(projectBytes)
	d := &DSNDecoy{sentinel: "dsn-" + randomHex(checkIDBytes)}

	db := docker.Create(t, dockertest.CreateSpec{
		Image:   decoyImage,
		Env:     map[string]string{"POSTGRES_USER": decoyUser, "POSTGRES_PASSWORD": password, "POSTGRES_DB": decoyUser},
		Publish: []uint16{decoyPort},
	})
	docker.Start(t, db)

	upstream := docker.Port(t, db, decoyPort)
	d.dsn = fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=disable", decoyUser, password, upstream, decoyUser)
	writeSentinelRow(t, d.dsn, d.sentinel)

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen for the DSN decoy: %v", err)
	}

	d.listener = listener

	go d.accept(upstream.String())

	t.Cleanup(func() {
		_ = listener.Close()

		d.wg.Wait()
	})

	return d
}

// Addr is the counting listener's address: the one a check is told to use.
func (d *DSNDecoy) Addr() string {
	return d.listener.Addr().String()
}

// Connections is how many connections reached the listener.
func (d *DSNDecoy) Connections() int {
	return int(d.connections.Load())
}

// SentinelIntact reads the sentinel row directly, never through the listener, and reports whether it
// is byte-identical to what was written.
func (d *DSNDecoy) SentinelIntact(t *testing.T) bool {
	t.Helper()

	return readSentinelRow(t, d.dsn) == d.sentinel
}

// accept counts and forwards every connection to the decoy database.
func (d *DSNDecoy) accept(upstream string) {
	for {
		conn, err := d.listener.Accept()
		if err != nil {
			return
		}

		d.connections.Add(1)
		d.wg.Go(func() { forward(conn, upstream) })
	}
}

// forward pipes one connection to upstream until either side ends.
func forward(conn net.Conn, upstream string) {
	defer func() { _ = conn.Close() }()

	up, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", upstream)
	if err != nil {
		return
	}

	defer func() { _ = up.Close() }()

	done := make(chan error, 2) //nolint:mnd // one per direction.

	go pipe(up, conn, done)
	go pipe(conn, up, done)

	// Either side ending ends the connection; how it ended is not the decoy's business.
	<-done //nolint:errcheck // how the connection ended is not the decoy's business, as above.
}

// pipe copies src to dst and reports how the copy ended.
func pipe(dst io.Writer, src io.Reader, done chan<- error) {
	_, err := io.Copy(dst, src)
	done <- err
}

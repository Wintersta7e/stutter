// Package line is the toy compose project's "other" dependency: a client-first line protocol over
// one counter kept on disk. It is neither a database nor a bus, so Stutter can only observe it as
// bytes, and its state lives in a directory, so a reset that does not restore that directory shows.
//
// The protocol: "INCR\n" answers the incremented value, persisted before the answer; "SEED <n>\n"
// sets it and answers "OK"; "GET\n" answers it; anything else answers "ERR".
package line

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

// The counter's file, and the temporary name a write goes through first.
const (
	counterFile = "counter"
	counterTemp = "counter.tmp"
	counterMode = 0o600
)

var (
	// errSeeded means the server was asked to refuse a directory that already holds a counter.
	errSeeded = errors.New("line: the counter already exists and LINE_EXIT_IF_SEEDED is set")
	// errDone means the server stopped after the INCRs it was asked to answer.
	errDone = errors.New("line: stopping after the INCRs LINE_EXIT_AFTER allows")
	// errReply means the server answered something other than the protocol's reply.
	errReply = errors.New("line: unexpected reply")
)

// Options are the server's lifecycle knobs.
type Options struct {
	// Rename moves the written temporary file over the counter; nil is os.Rename.
	Rename func(from, to string) error
	// ListenDelay is how long Listen waits before it listens.
	ListenDelay time.Duration
	// ExitAfter stops the server after this many INCRs; zero never does.
	ExitAfter int
	// ExitIfSeeded makes Serve refuse a directory that already holds a counter.
	ExitIfSeeded bool
}

// Listen waits the options' listen delay, then listens on addr: until then, a dial is refused.
func Listen(ctx context.Context, addr string, opts Options) (net.Listener, error) {
	select {
	case <-time.After(opts.ListenDelay):
	case <-ctx.Done():
		return nil, fmt.Errorf("line: waiting to listen: %w", ctx.Err())
	}

	var config net.ListenConfig

	ln, err := config.Listen(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("line: listen: %w", err)
	}

	return ln, nil
}

// server is one Serve call's state.
type server struct {
	stop    chan error
	dir     string
	opts    Options
	value   int
	incrs   int
	mu      sync.Mutex
	stopped sync.Once
}

// Serve answers the protocol on ln over the counter in dataDir until ctx ends, or until the
// options stop it. It closes ln.
func Serve(ctx context.Context, ln net.Listener, dataDir string, opts Options) error {
	defer func() { _ = ln.Close() }()

	value, found, err := load(dataDir)
	if err != nil {
		return err
	}

	if found && opts.ExitIfSeeded {
		return errSeeded
	}

	if opts.Rename == nil {
		opts.Rename = os.Rename
	}

	s := &server{stop: make(chan error, 1), opts: opts, dir: dataDir, value: value}

	go s.accept(ln)

	select {
	case <-ctx.Done():
		return nil
	case err := <-s.stop:
		return err
	}
}

// accept hands every connection to its own goroutine until ln closes.
func (s *server) accept(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			s.end(nil)

			return
		}

		go s.handle(conn)
	}
}

// end stops Serve with err, once.
func (s *server) end(err error) {
	s.stopped.Do(func() { s.stop <- err })
}

// handle answers every command on one connection until the client closes it.
func (s *server) handle(conn net.Conn) {
	defer func() { _ = conn.Close() }()

	scanner := bufio.NewScanner(conn)
	for scanner.Scan() {
		reply, last, err := s.answer(scanner.Text())
		if err != nil {
			s.end(err)

			return
		}

		if _, err := conn.Write([]byte(reply + "\n")); err != nil {
			return
		}

		if last {
			s.end(errDone)

			return
		}
	}
}

// answer applies one command and returns its reply, and whether it was the last INCR allowed.
//
//nolint:nonamedreturns // the reply and the stop flag are both bools-or-strings a reader must tell apart.
func (s *server) answer(command string) (reply string, last bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	verb, arg, _ := strings.Cut(strings.TrimSpace(command), " ")

	switch verb {
	case "INCR":
		if err := s.persist(s.value + 1); err != nil {
			return "", false, err
		}

		s.incrs++

		return strconv.Itoa(s.value), s.opts.ExitAfter > 0 && s.incrs >= s.opts.ExitAfter, nil
	case "SEED":
		n, err := strconv.Atoi(arg)
		if err != nil {
			return "ERR", false, nil
		}

		if err := s.persist(n); err != nil {
			return "", false, err
		}

		return "OK", false, nil
	case "GET":
		return strconv.Itoa(s.value), false, nil
	default:
		return "ERR", false, nil
	}
}

// persist writes value atomically: a temporary file, synced, renamed over the counter, and the
// directory synced, so a crash leaves the old value or the new one and never half of either.
func (s *server) persist(value int) error {
	temp := filepath.Join(s.dir, counterTemp)

	file, err := os.OpenFile(temp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, counterMode)
	if err != nil {
		return fmt.Errorf("line: open the counter: %w", err)
	}

	if _, err := file.WriteString(strconv.Itoa(value) + "\n"); err != nil {
		_ = file.Close()

		return fmt.Errorf("line: write the counter: %w", err)
	}

	if err := file.Sync(); err != nil {
		_ = file.Close()

		return fmt.Errorf("line: sync the counter: %w", err)
	}

	if err := file.Close(); err != nil {
		return fmt.Errorf("line: close the counter: %w", err)
	}

	if err := s.opts.Rename(temp, filepath.Join(s.dir, counterFile)); err != nil {
		return fmt.Errorf("line: rename the counter: %w", err)
	}

	if err := syncDir(s.dir); err != nil {
		return err
	}

	s.value = value

	return nil
}

// syncDir syncs a directory, so a rename inside it is durable.
func syncDir(dir string) error {
	handle, err := os.Open(dir)
	if err != nil {
		return fmt.Errorf("line: open the data directory: %w", err)
	}

	defer func() { _ = handle.Close() }()

	if err := handle.Sync(); err != nil {
		return fmt.Errorf("line: sync the data directory: %w", err)
	}

	return nil
}

// load reads the counter in dir; a missing file is zero, and reports whether one was found.
func load(dir string) (int, bool, error) {
	content, err := os.ReadFile(filepath.Join(dir, counterFile))
	if errors.Is(err, fs.ErrNotExist) {
		return 0, false, nil
	}

	if err != nil {
		return 0, false, fmt.Errorf("line: read the counter: %w", err)
	}

	value, err := strconv.Atoi(strings.TrimSpace(string(content)))
	if err != nil {
		return 0, true, fmt.Errorf("line: the counter file holds %q: %w", content, err)
	}

	return value, true, nil
}

// seedPatience bounds how long Seed keeps trying a server that does not answer yet. A seed job runs as
// soon as compose has started the server, which may listen only later; the bound stays far below a
// job's (waits.Job), so a server that never listens still fails the job.
const seedPatience = 30 * time.Second

// seedRetry is the pause between two attempts to reach a server still starting.
const seedRetry = 100 * time.Millisecond

// Seed sets the counter of the server at addr to value, trying again for up to seedPatience while the
// server does not answer. SEED only sets the counter, so an attempt the server may have heard is safe to
// repeat.
func Seed(ctx context.Context, addr string, value int) error {
	ctx, cancel := context.WithTimeout(ctx, seedPatience)
	defer cancel()

	for {
		reply, err := exchange(ctx, addr, "SEED "+strconv.Itoa(value), keepOpen)

		switch {
		case err == nil && reply != "OK":
			return fmt.Errorf("%w to SEED: %q", errReply, reply)
		case err == nil:
			return nil
		default:
		}

		select {
		case <-ctx.Done():
			return err
		case <-time.After(seedRetry):
		}
	}
}

// Get reads the counter of the server at addr.
func Get(ctx context.Context, addr string) (int, error) {
	return number(ctx, addr, "GET", keepOpen)
}

// Incr increments the counter of the server at addr and returns the new value.
func Incr(ctx context.Context, addr string) (int, error) {
	return number(ctx, addr, "INCR", keepOpen)
}

// IncrHalfClosed is Incr from a client that half-closes once its request is sent, so the reply
// crosses a connection whose client side has already ended.
func IncrHalfClosed(ctx context.Context, addr string) (int, error) {
	return number(ctx, addr, "INCR", halfClose)
}

// Probe dials addr once and hangs up, sending nothing.
func Probe(ctx context.Context, addr string) error {
	var dialer net.Dialer

	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return fmt.Errorf("line: probe %s: %w", addr, err)
	}

	return conn.Close() //nolint:wrapcheck // a close of a connection nothing was sent on.
}

// number sends a command whose reply is the counter.
func number(ctx context.Context, addr, command string, afterSend func(net.Conn) error) (int, error) {
	reply, err := exchange(ctx, addr, command, afterSend)
	if err != nil {
		return 0, err
	}

	value, err := strconv.Atoi(reply)
	if err != nil {
		return 0, fmt.Errorf("%w to %s: %q", errReply, command, reply)
	}

	return value, nil
}

// keepOpen leaves a connection open for its reply.
func keepOpen(net.Conn) error { return nil }

// halfClose ends a connection's client side once its request is sent.
func halfClose(conn net.Conn) error {
	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return nil
	}

	return tcp.CloseWrite() //nolint:wrapcheck // named with its command by exchange.
}

// exchange sends one command on a connection of its own, does afterSend to the connection, and
// reads the one-line reply.
func exchange(ctx context.Context, addr, command string, afterSend func(net.Conn) error) (string, error) {
	var dialer net.Dialer

	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return "", fmt.Errorf("line: dial %s: %w", addr, err)
	}

	defer func() { _ = conn.Close() }()

	if deadline, ok := ctx.Deadline(); ok {
		if err = conn.SetDeadline(deadline); err != nil {
			return "", fmt.Errorf("line: set the deadline: %w", err)
		}
	}

	if _, err = conn.Write([]byte(command + "\n")); err != nil {
		return "", fmt.Errorf("line: send %s: %w", command, err)
	}

	if err = afterSend(conn); err != nil {
		return "", fmt.Errorf("line: after sending %s: %w", command, err)
	}

	reply, err := bufio.NewReader(conn).ReadString('\n')
	if err != nil {
		return "", fmt.Errorf("line: read the reply to %s: %w", command, err)
	}

	return strings.TrimSpace(reply), nil
}

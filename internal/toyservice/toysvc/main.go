// Command toysvc is the toy compose project's one binary: the service under test and every helper
// its compose project runs, each a subcommand, so a single static image serves them all.
//
//	serve              the six consumers
//	migrate            the database job
//	line               the line dependency, on port 7000
//	line-seed <n>      the job that seeds the line dependency's counter
//	health <addr>      one TCP dial, for a healthcheck
//	stream-job         the job that creates the stream over the bus
//	raw <addr> <text>  dial addr, send text, and hang up
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/Wintersta7e/stutter/internal/toyservice"
	"github.com/Wintersta7e/stutter/internal/toyservice/line"
	"github.com/Wintersta7e/stutter/internal/toyservice/migrate"
	"github.com/Wintersta7e/stutter/internal/toyservice/streamjob"
)

// Exit codes beyond a knob's own.
const (
	exitFailed = 1
	exitUsage  = 2
)

// The line dependency's listen address and default data directory, and how long a client
// subcommand waits.
const (
	lineListen  = ":7000"
	lineData    = "/var/lib/line"
	clientWait  = 10 * time.Second
	rawLinger   = 500 * time.Millisecond
	rawArgCount = 3
)

// errUsage means the arguments name no subcommand this binary has.
var errUsage = errors.New("usage: toysvc serve|migrate|line|line-seed <n>|health <addr>|stream-job|raw <addr> <text>")

func main() {
	os.Exit(run(context.Background(), os.Args[1:], os.Getenv))
}

// run dispatches one subcommand and returns the process's exit code.
func run(ctx context.Context, args []string, getenv func(string) string) int {
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))

	cfg, err := toyservice.ConfigFromEnv(getenv)
	if err != nil {
		logger.Error("reading the environment failed", "error", err.Error())

		return exitUsage
	}

	cfg.Log = logger

	ctx, stop := signals(ctx, cfg)
	defer stop()

	err = dispatch(ctx, args, cfg, getenv)

	var exit *toyservice.ExitError

	switch {
	case err == nil:
		return 0
	case errors.As(err, &exit):
		return exit.Code
	case errors.Is(err, errUsage):
		logger.Error(err.Error())

		return exitUsage
	default:
		logger.Error("failed", "error", err.Error())

		return exitFailed
	}
}

// signals cancels the returned context on SIGINT, and on SIGTERM unless the service is told to
// ignore it.
func signals(ctx context.Context, cfg toyservice.Config) (context.Context, context.CancelFunc) {
	if cfg.Knobs.IgnoreTerm {
		signal.Ignore(syscall.SIGTERM)

		return signal.NotifyContext(ctx, os.Interrupt)
	}

	return signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
}

// dispatch runs the subcommand args name.
func dispatch(ctx context.Context, args []string, cfg toyservice.Config, getenv func(string) string) error {
	if len(args) == 0 {
		return errUsage
	}

	switch args[0] {
	case "serve":
		return toyservice.Serve(ctx, cfg) //nolint:wrapcheck // the service's own errors name their step.
	case "migrate":
		return migrate.Run(ctx, cfg.DatabaseURL, getenv, os.Stderr) //nolint:wrapcheck // named by the job.
	case "line":
		return serveLine(ctx, cfg)
	case "stream-job":
		return streamjob.Run(ctx, cfg.Job) //nolint:wrapcheck // named by the job.
	default:
		return clientCommand(ctx, args, cfg)
	}
}

// clientCommand runs the subcommands that dial something and end.
func clientCommand(ctx context.Context, args []string, cfg toyservice.Config) error {
	ctx, cancel := context.WithTimeout(ctx, clientWait)
	defer cancel()

	switch {
	case args[0] == "line-seed" && len(args) == 2:
		value, err := strconv.Atoi(args[1])
		if err != nil {
			return errUsage
		}

		return line.Seed(ctx, cfg.LineAddr, value) //nolint:wrapcheck // the line client names its step.
	case args[0] == "health" && len(args) == 2:
		return line.Probe(ctx, args[1]) //nolint:wrapcheck // the line client names its step.
	case args[0] == "raw" && len(args) == rawArgCount:
		return raw(ctx, args[1], args[2])
	default:
		return errUsage
	}
}

// serveLine runs the line dependency over its data directory.
func serveLine(ctx context.Context, cfg toyservice.Config) error {
	dir := cfg.LineData
	if dir == "" {
		dir = lineData
	}

	ln, err := line.Listen(ctx, lineListen, cfg.Line)
	if err != nil {
		return err //nolint:wrapcheck // the line server names its step.
	}

	return line.Serve(ctx, ln, dir, cfg.Line) //nolint:wrapcheck // the line server names its step.
}

// raw dials addr, sends text, lingers for a reply it does not read, and hangs up: a stranger's
// connection, not a client of anything.
func raw(ctx context.Context, addr, text string) error {
	var dialer net.Dialer

	conn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err //nolint:wrapcheck // the dial error names the address it tried.
	}

	defer func() { _ = conn.Close() }()

	if _, err := conn.Write([]byte(text)); err != nil {
		return err //nolint:wrapcheck // a write error on the one connection this command opens.
	}

	time.Sleep(rawLinger)

	return nil
}

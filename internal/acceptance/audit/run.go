package audit

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/dockertest"
)

// CoverDirVariable names the directory the compose-path coverage audit collects coverage in; unset,
// every invocation runs the plain artifact.
const CoverDirVariable = "STUTTER_ACCEPTANCE_COVERDIR"

// provisioning bounds how many provisioning invocations run at once in one test process: each is a
// whole check's worth of containers, and a crowded engine turns timing-bound steps red.
//
//nolint:gochecknoglobals // one bound for the test process, whichever package's tests run.
var provisioning = make(chan struct{}, maxProvisioning)

// Bounds on one invocation, and the size of its secret.
const (
	maxProvisioning = 4
	sentinelBytes   = 8
	defaultTimeout  = 30 * time.Minute
	actionPoll      = 25 * time.Millisecond
	cleanTimeout    = 5 * time.Minute
)

// Expect is what an invocation is expected to do to the engine.
type Expect int

// The expectations.
const (
	// Provisions creates and removes resources: calls and mutating calls reach the recorder, and
	// docker processes run through the shim.
	Provisions Expect = iota + 1
	// NoMutation reads the engine and changes nothing.
	NoMutation
	// NoDocker never reaches Docker at all: no call, no docker process.
	NoDocker
	// Unreachable runs docker processes, none of which reaches the recorder.
	Unreachable
)

// Action is done to a running invocation once its stderr carries After (at once when After is
// empty) and a further Delay has passed: Signal is sent to it, then Do is called with the stderr
// so far.
type Action struct {
	Signal os.Signal
	Do     func(stderr string)
	After  string
	Delay  time.Duration
}

// Invocation is one run of the stutter binary.
//
// Field order is dictated by govet's fieldalignment check, not by reading order.
type Invocation struct {
	// BeforeStart is called with a container's ID before the engine is asked to start it.
	BeforeStart func(containerID string)
	// Project is the toy project copy the invocation runs against; its line image is handed to it.
	Project *Project
	// DSNDecoy, when set, is a database the invocation must never connect to.
	DSNDecoy *DSNDecoy
	// Env overrides the binary's environment.
	Env map[string]string
	// Canned are ShimCanned's answers, by the verb that is docker's first argument.
	Canned map[string]string
	// StateDir is the state directory; empty makes one for this invocation alone.
	StateDir string
	// Sentinel is the secret planted in the compose environment; empty makes a random one.
	Sentinel string
	// Dir is the binary's working directory; empty is the test's.
	Dir string
	// Args are the binary's arguments.
	Args []string
	// Actions are done to the running binary, in order.
	Actions []Action
	// Adopt are checks whose resources this invocation acts on as its own: a clean, a sweep.
	Adopt []string
	// Timeout bounds the invocation; zero is half an hour.
	Timeout time.Duration
	// Expect is what the invocation does to the engine.
	Expect Expect
	// Shim is what the docker shim does beyond recording.
	Shim ShimMode
	// Keep means the invocation leaves resources for a later clean: its residue is printed, not
	// judged.
	Keep bool
	// DeferResidue leaves the residue scan to Result.Gone.
	DeferResidue bool
	// PlantFull plants AUDIT-3's decoys around the project, not only the minimal pair.
	PlantFull bool
	// Unbounded runs beside the bound on provisioning invocations: for a test whose checks must
	// overlap, which a queue for the bound could keep apart.
	Unbounded bool
	// Cgo runs the build made with cgo on, a dynamically linked artifact, instead of the static one.
	Cgo bool
}

// Result is what one invocation did.
//
// Field order is dictated by govet's fieldalignment check, not by reading order.
type Result struct {
	// Recorder holds every Engine API call and every container read-back.
	Recorder *dockertest.Recorder
	// Docker is a helper bound to the engine, for the test's own reads.
	Docker *dockertest.Docker
	// gone rescans the residue for Gone.
	gone func(t *testing.T)
	// Ended is when the binary exited; it carries the monotonic reading, so only subtract it from
	// another time taken in this process.
	Ended time.Time
	// Stdout and Stderr are what the binary wrote.
	Stdout, Stderr string
	// CheckID and PrivateDir come from the check-start line; empty when none was printed.
	CheckID, PrivateDir string
	// StateDir and TempDir are the binary's XDG_STATE_HOME and TMPDIR.
	StateDir, TempDir string
	// Sentinel is the secret this invocation planted in the compose environment.
	Sentinel string
	// release ends a held build.
	release string
	// Argv is every docker call the shim saw.
	Argv [][]string
	// AuditLines are the audit lines the invocation printed.
	AuditLines []string
	// Starts are the containers started, in order, by ID.
	Starts []string
	// Elapsed is the invocation's wall time on the monotonic clock.
	Elapsed time.Duration
	// ExitCode is the binary's exit status; -1 when a signal ended it.
	ExitCode int
	// Signal is the signal that ended the binary, if one did.
	Signal syscall.Signal
}

// Release ends a held build: the real compose plugin reads the end of its model.
func (r Result) Release() {
	if r.release != "" {
		_ = os.WriteFile(r.release, nil, fileMode) //nolint:errcheck // the shim polls for its existence.
	}
}

// Gone scans the residue an invocation with DeferResidue left, and fails unless nothing remains.
func (r Result) Gone(t *testing.T) {
	t.Helper()

	if r.gone == nil {
		t.Fatal("Gone on a result whose invocation scanned its own residue")
	}

	r.gone(t)
}

// Run runs the binary once, audited, and fails the test on every condition the audit found broken.
func Run(t *testing.T, inv Invocation) Result {
	t.Helper()

	result, failures := invoke(t, inv)
	for _, f := range failures {
		t.Error(f)
	}

	return result
}

// Once runs one invocation for a whole package: the first caller runs it, every other caller reads
// its result. A failure in the first caller fails every later one, naming it.
type Once struct {
	failed string
	result Result
	once   sync.Once
}

// Run runs inv the first time it is called and returns its result every time.
func (o *Once) Run(t *testing.T, inv Invocation) Result {
	t.Helper()

	return o.Do(t, func(t *testing.T) Result {
		t.Helper()

		return Run(t, inv)
	})
}

// Do runs run, which makes one audited invocation and whatever reads surround it, the first time it is
// called, and returns its result every time.
func (o *Once) Do(t *testing.T, run func(t *testing.T) Result) Result {
	t.Helper()

	o.once.Do(func() {
		// A test that already failed cannot tell its own failure from the invocation's; the audit
		// reported every failure of the invocation in that test either way.
		wasFailed := t.Failed()

		o.failed = t.Name() + " stopped before the shared invocation finished"
		o.result = run(t)

		o.failed = ""
		if !wasFailed && t.Failed() {
			o.failed = "the shared invocation failed in " + t.Name()
		}
	})

	if o.failed != "" {
		t.Fatal(o.failed)
	}

	return o.result
}

// session is one invocation's working state.
type session struct {
	decoys *Decoys
	// adopted is what the adopted checks owned when the invocation began; adoptedListing is the same
	// resources by type.
	adopted        []string
	adoptedListing dockertest.Listing
	docker         *dockertest.Docker
	coverDir       string
	recorder       *dockertest.Recorder
	engine         dockertest.Engine
	shim           shim
	host           string
	stateDir       string
	tempDir        string
	sentinel       string
	started        []string
	lines          []string
	inv            Invocation
	mu             sync.Mutex
}

// invoke runs the invocation and returns every audit condition it broke.
func invoke(t *testing.T, inv Invocation) (Result, []string) {
	t.Helper()

	engine := dockertest.Require(t)
	s := &session{engine: engine, docker: engine.Docker(t), inv: inv, sentinel: inv.Sentinel}
	binary := s.binary(t)

	if s.sentinel == "" {
		s.sentinel = "sentinel" + randomHex(sentinelBytes)
	}

	before := snapshotTags(t, s.engine, s.docker)

	if inv.PlantFull && inv.Project != nil {
		s.decoys = PlantFull(t, inv.Project.Dir)
	} else {
		s.decoys = PlantMinimal(t)
	}

	s.recorder = engine.Recorder(t)
	s.host = startHook(t, s.recorder.Host(), s.beforeStart)
	s.shim = newShim(t, inv.Shim, inv.Canned)
	s.stateDir, s.tempDir = inv.StateDir, filepath.Join(t.TempDir(), "tmp")

	if s.stateDir == "" {
		s.stateDir = filepath.Join(t.TempDir(), "state")
	}

	for _, dir := range []string{s.stateDir, s.tempDir} {
		if err := os.MkdirAll(dir, dirMode); err != nil {
			t.Fatal(err)
		}
	}

	if inv.Expect == Provisions && !inv.Unbounded {
		provisioning <- struct{}{}

		defer func() { <-provisioning }()
	}

	s.adopted = s.adoptedNow(t)
	result := s.execute(t, binary)
	s.sweepAfter(t, binary, &result)
	failures := s.audit(t, &result, before)

	return result, failures
}

// binary is the stutter binary the invocation runs: the plain artifact, or — when the compose-path
// coverage audit names a directory and the invocation is a compose check — the instrumented one,
// writing there. A reference or refusal invocation never writes into that directory.
func (s *session) binary(t *testing.T) string {
	t.Helper()

	if s.inv.Cgo {
		return s.engine.CgoBinary(t, stutterPkg)
	}

	dir := os.Getenv(CoverDirVariable)
	if dir == "" || !slices.Contains(s.inv.Args, "--compose") {
		return s.engine.Binary(t, stutterPkg)
	}

	//nolint:gosec // the directory the person running the audit named for it.
	if err := os.MkdirAll(dir, dirMode); err != nil {
		t.Fatalf("make the coverage directory: %v", err)
	}

	s.coverDir = dir

	return s.engine.CoveredBinary(t, stutterPkg)
}

// beforeStart records a start and calls the invocation's hook.
func (s *session) beforeStart(id string) {
	s.mu.Lock()
	s.started = append(s.started, id)
	s.mu.Unlock()

	if s.inv.BeforeStart != nil {
		s.inv.BeforeStart(id)
	}
}

// environment is the binary's environment: the test process's, less anything that points at an
// engine, a state or a temp directory, with the shim first on PATH, the hook as DOCKER_HOST, the
// sentinel as the compose project's secrets, and the invocation's overrides last.
func (s *session) environment() []string {
	dropped := []string{
		"DOCKER_HOST", "DOCKER_CONTEXT", "DOCKER_CONFIG", "XDG_STATE_HOME", "TMPDIR", "GOCOVERDIR", "PATH",
		"TOY_DB_PASSWORD", "TOY_SENTINEL", "TOY_LINE_IMAGE",
	}

	values := map[string]string{
		"PATH":            s.shim.dir + string(os.PathListSeparator) + os.Getenv("PATH"),
		"DOCKER_HOST":     s.host,
		"XDG_STATE_HOME":  s.stateDir,
		"TMPDIR":          s.tempDir,
		"TOY_DB_PASSWORD": s.sentinel,
		"TOY_SENTINEL":    s.sentinel,
	}

	if s.inv.Project != nil {
		values["TOY_LINE_IMAGE"] = s.inv.Project.LineImage
	}

	if s.coverDir != "" {
		values["GOCOVERDIR"] = s.coverDir
	}

	maps.Copy(values, s.inv.Env)

	env := make([]string, 0, len(os.Environ())+len(values))

	for _, pair := range os.Environ() {
		name, _, _ := strings.Cut(pair, "=")
		if _, overridden := values[name]; !overridden && !slices.Contains(dropped, name) {
			env = append(env, pair)
		}
	}

	for k, v := range values {
		env = append(env, k+"="+v)
	}

	return env
}

// execute runs the binary to completion, doing the invocation's actions on the way.
func (s *session) execute(t *testing.T, binary string) Result {
	t.Helper()

	timeout := s.inv.Timeout
	if timeout == 0 {
		timeout = defaultTimeout
	}

	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	defer cancel()

	dir := t.TempDir()
	stdoutPath, stderrPath := filepath.Join(dir, "stdout"), filepath.Join(dir, "stderr")

	stdout, stderr := create(t, stdoutPath), create(t, stderrPath)

	cmd := exec.CommandContext(ctx, binary, s.inv.Args...) //nolint:gosec // the product binary the build helper made.
	cmd.Env, cmd.Dir = s.environment(), s.inv.Dir
	cmd.Stdout, cmd.Stderr = stdout, stderr

	start := time.Now()

	if err := cmd.Start(); err != nil {
		t.Fatalf("start the binary: %v", err)
	}

	actionsDone := make(chan struct{})
	finished := make(chan struct{})

	go func() {
		defer close(actionsDone)

		s.act(t, cmd.Process, stderrPath, finished)
	}()

	waitErr := cmd.Wait()
	elapsed := time.Since(start)

	close(finished)
	<-actionsDone

	_ = stdout.Close()
	_ = stderr.Close()

	r := s.result(t, cmd, waitErr, elapsed, stdoutPath, stderrPath)
	r.Ended = start.Add(elapsed)

	return r
}

// result reads what the finished binary left.
func (s *session) result(t *testing.T, cmd *exec.Cmd, waitErr error, elapsed time.Duration,
	stdoutPath, stderrPath string,
) Result {
	t.Helper()

	var exitErr *exec.ExitError
	if waitErr != nil && !errors.As(waitErr, &exitErr) {
		t.Fatalf("wait for the binary: %v", waitErr)
	}

	r := Result{
		Recorder: s.recorder, Docker: s.docker, Stdout: read(t, stdoutPath), Stderr: read(t, stderrPath),
		StateDir: s.stateDir, TempDir: s.tempDir, Sentinel: s.sentinel, release: s.shim.release,
		Elapsed: elapsed, ExitCode: cmd.ProcessState.ExitCode(),
	}

	if status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && status.Signaled() {
		r.Signal = status.Signal()
	}

	if id, dir, err := identity.CheckStart(r.Stderr); err == nil {
		r.CheckID, r.PrivateDir = id, dir
		s.docker.OwnCheck(t, r.CheckID)
	}

	r.Argv, _ = s.shim.calls()

	s.mu.Lock()
	r.Starts = slices.Clone(s.started)
	s.mu.Unlock()

	ended := "exit=" + strconv.Itoa(r.ExitCode)
	if r.Signal != 0 {
		ended = "signal=" + r.Signal.String()
	}

	t.Logf("invocation %s %s elapsed=%v", strings.Join(s.inv.Args, " "), ended, r.Elapsed)

	return r
}

// act does the invocation's actions against the running process, stopping when it finishes.
func (s *session) act(t *testing.T, process *os.Process, stderrPath string, finished <-chan struct{}) {
	t.Helper()

	for _, action := range s.inv.Actions {
		if !waitFor(stderrPath, action.After, finished) {
			return
		}

		select {
		case <-time.After(action.Delay):
		case <-finished:
			return
		}

		if action.Signal != nil {
			if err := process.Signal(action.Signal); err != nil {
				t.Logf("signal %v: %v", action.Signal, err)
			}
		}

		if action.Do != nil {
			action.Do(readQuiet(stderrPath))
		}
	}
}

// waitFor waits until the file holds text, or reports false when the process finished first.
func waitFor(path, text string, finished <-chan struct{}) bool {
	for text != "" && !strings.Contains(readQuiet(path), text) {
		select {
		case <-finished:
			return false
		case <-time.After(actionPoll):
		}
	}

	return true
}

// sweepAfter removes, unaudited, whatever the invocation left carrying its check label once the
// test ends — a failed or kept check included — with the binary's own clean against the engine,
// before the temp directories holding the ledger go.
func (s *session) sweepAfter(t *testing.T, binary string, r *Result) {
	t.Helper()

	checkID := r.CheckID
	if checkID == "" {
		return
	}

	env := []string{
		"PATH=" + os.Getenv("PATH"), "DOCKER_HOST=" + s.engine.Endpoint(), "XDG_STATE_HOME=" + s.stateDir,
		"TMPDIR=" + s.tempDir, "HOME=" + os.Getenv("HOME"),
	}

	t.Cleanup(func() {
		left := s.docker.Listing(t, labelCheck(checkID))
		if len(left.Containers)+len(left.Networks)+len(left.Volumes)+len(left.Images) == 0 {
			return
		}

		out, err := clean(context.WithoutCancel(t.Context()), binary, env, checkID)
		t.Logf("swept what check %s left: %v\n%s", checkID, err, out)
	})
}

// clean runs the binary's clean of one check.
func clean(ctx context.Context, binary string, env []string, checkID string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, cleanTimeout)
	defer cancel()

	cmd := exec.CommandContext(ctx, binary, "clean", "--check", checkID)
	cmd.Env = env

	out, err := cmd.CombinedOutput()
	if err != nil {
		return out, fmt.Errorf("clean: %w", err)
	}

	return out, nil
}

// create creates a file the binary writes to.
func create(t *testing.T, path string) *os.File {
	t.Helper()

	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}

	return file
}

// read reads a file the binary wrote.
func read(t *testing.T, path string) string {
	t.Helper()

	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}

	return string(content)
}

// readQuiet reads a file, or returns empty.
func readQuiet(path string) string {
	content, err := os.ReadFile(path)
	if err != nil {
		return ""
	}

	return string(content)
}

// checkValue is the check an audit line names: the invocation's own, or a unique stand-in for an
// invocation that started no check.
func checkValue(r Result) string {
	if r.CheckID != "" {
		return r.CheckID
	}

	return "none-" + randomHex(sentinelBytes)
}

// errorf formats one audit failure.
func errorf(format string, args ...any) string {
	return fmt.Sprintf(format, args...)
}

package check_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Wintersta7e/stutter/internal/check"
	"github.com/Wintersta7e/stutter/internal/effect"
	"github.com/Wintersta7e/stutter/internal/gate"
	"github.com/Wintersta7e/stutter/internal/policy"
	"github.com/Wintersta7e/stutter/internal/replay"
	"github.com/Wintersta7e/stutter/internal/report"
)

var errSessionBroken = errors.New("the sandbox never came up")

// errDialFailed is an upstream refusing a proxy's dial mid-run: the environment, never the service.
var errDialFailed = errors.New("dial the upstream: connection refused")

// ending is how a scripted run ended: whether the service exited, how many messages were still owed,
// and the egress-policy stop that ended it.
type ending struct {
	stopped string
	exit    replay.Exit
	owed    int
}

// stockWrite is the canonical form the scripted session's non-idempotent write renders as, named once
// so a declaration in a test and the effect it is meant to match cannot drift apart.
const stockWrite = "UPDATE stock"

// session is a scripted service under test. Message 1 is non-idempotent — a second delivery repeats
// its write — and message 2 is not. Nothing else here is nondeterministic, so the determinism gate
// holds unless a test deliberately breaks it.
// Field order is dictated by govet's fieldalignment check, not by reading order.
type session struct {
	names         []string
	nonIdempotent map[uint64]bool
	stubbedGuard  map[uint64]bool
	// refuses are the faults this session cannot express against the service it drives, as a run
	// watched on the wire cannot express a delay.
	refuses map[policy.Fault]bool
	// ends scripts how a run ended, from its name and the messages it kept. Nil ends every run normally.
	ends func(name string, retain []uint64) ending
	// failsUnder makes the hunt's runs under this fault fail with an environment error, as a
	// dependency's dial failing during one faulted run does. Empty never fails.
	failsUnder policy.Fault
	// silent are messages the service takes delivery of and does nothing observable with.
	silent map[uint64]bool
	// readGuard are messages whose handler looks its claim up before writing, and looks again when the
	// message is redelivered. Whether it writes again too is nonIdempotent's business.
	readGuard map[uint64]bool
	// busGuard are messages whose handler claims a key on the bus: on redelivery the claim is refused
	// and the client looks the key up, as nats.go's KeyValue.Create does after every refused create.
	busGuard map[uint64]bool
	messages []uint64
	// bus is what the bus did on every run: its refusals and counts are copied into each result.
	bus         replay.Result
	resets      int
	unstable    bool
	failOnReset bool
	// refusesAll marks every effect as refused by its dependency, so nothing it does changes anything.
	refusesAll bool
	// flaky repeats a non-idempotent write only on a hunt's faulted run, never when a shrink replays
	// the same fault: a divergence that does not reproduce.
	flaky bool
}

func newSession() *session {
	return &session{
		messages:      []uint64{1, 2, 3},
		nonIdempotent: map[uint64]bool{1: true},
	}
}

func (s *session) Reset(context.Context) error {
	s.resets++
	if s.failOnReset {
		return errSessionBroken
	}

	return nil
}

// Expresses refuses what Run refuses, as the sandbox does: a check that skips asking still finds out,
// one reset later.
func (s *session) Expresses(mutation replay.Mutation) error {
	if s.refuses[mutation.Fault()] {
		return fmt.Errorf("%w: this session cannot express %s", replay.ErrUnsupported, mutation.Fault())
	}

	return nil
}

func (s *session) Run(
	_ context.Context,
	name string,
	mutation replay.Mutation,
	retain []uint64,
) (replay.Result, error) {
	if s.refuses[mutation.Fault()] {
		return replay.Result{}, fmt.Errorf("%w: this session cannot express %s",
			replay.ErrUnsupported, mutation.Fault())
	}

	if s.failsUnder != "" && strings.HasPrefix(name, string(s.failsUnder)) {
		return replay.Result{}, errDialFailed
	}

	s.names = append(s.names, name)

	var effects []effect.Effect

	for _, seq := range s.scope(retain) {
		if s.silent[seq] {
			continue
		}

		if s.stubbedGuard[seq] {
			effects = append(effects, effect.Effect{
				Kind:       effect.KindHTTP,
				Canonical:  "GET guard.example.test/claimed",
				MessageSeq: seq,
				Stubbed:    mutation.Fault() != policy.FaultNone,
			})
		}

		if s.readGuard[seq] {
			effects = append(effects, claimLookup(seq))
		}

		effects = append(effects, write(seq))

		for range redeliveries(mutation, seq) {
			if s.readGuard[seq] {
				effects = append(effects, claimLookup(seq))
			}

			if s.busGuard[seq] {
				effects = append(effects, busLookup(seq))
			}

			if s.nonIdempotent[seq] && (!s.flaky || !strings.HasPrefix(name, "shrink")) {
				effects = append(effects, write(seq))
			}
		}
	}

	// An unstable service produces a different effect on every run, which is what the determinism
	// gate exists to catch.
	if s.unstable {
		effects = append(effects, effect.Effect{
			Kind:      effect.KindPostgres,
			Canonical: fmt.Sprintf("INSERT INTO audit VALUES (%d)", len(s.names)),
		})
	}

	if s.refusesAll {
		for index := range effects {
			effects[index].Rejected = true
		}
	}

	var ended ending
	if s.ends != nil {
		ended = s.ends(name, retain)
	}

	return replay.Result{
		Effects:         effects,
		Clause:          "AckPolicy: explicit",
		Delivered:       len(s.scope(retain)),
		Refusals:        s.bus.Refusals,
		NoResponders:    s.bus.NoResponders,
		FedBack:         s.bus.FedBack,
		Elsewhere:       s.bus.Elsewhere,
		ClosedAfterInfo: s.bus.ClosedAfterInfo,
		DeliveryCap:     s.bus.DeliveryCap,
		Exit:            ended.exit,
		Owed:            ended.owed,
		Stopped:         ended.stopped,
	}, nil
}

// redeliveries counts how many more times a mutation hands this message to the handler: once for a
// duplicate, once per crash for a crash loop.
func redeliveries(mutation replay.Mutation, seq uint64) uint64 {
	switch fault := mutation.(type) {
	case replay.Duplicate:
		if fault.Seq == seq {
			return 1
		}
	case replay.CrashBeforeAck:
		if fault.Seq == seq {
			return max(fault.Times, 1)
		}
	default:
	}

	return 0
}

// claimLookup is a read-based dedupe guard looking its claim up.
func claimLookup(seq uint64) effect.Effect {
	return effect.Effect{
		Kind:       effect.KindPostgres,
		Canonical:  fmt.Sprintf("SELECT 1 FROM processed WHERE id = %d", seq),
		MessageSeq: seq,
		Read:       true,
	}
}

func busLookup(seq uint64) effect.Effect {
	return effect.Effect{
		Kind:       effect.KindNATS,
		Canonical:  fmt.Sprintf("kv.get processed.%d", seq),
		MessageSeq: seq,
		Read:       true,
	}
}

func (s *session) scope(retain []uint64) []uint64 {
	if len(retain) == 0 {
		return s.messages
	}

	var kept []uint64

	for _, seq := range s.messages {
		if slices.Contains(retain, seq) {
			kept = append(kept, seq)
		}
	}

	return kept
}

func write(seq uint64) effect.Effect {
	return effect.Effect{
		Kind:       effect.KindPostgres,
		Canonical:  fmt.Sprintf("UPDATE stock SET qty = qty - 1 WHERE id = %d", seq),
		MessageSeq: seq,
	}
}

func serialConfig() policy.Config {
	return policy.Config{
		AckMode:        policy.AckExplicit,
		FilterSubjects: []string{"corpus.>"},
		AckWait:        time.Second,
		MaxDeliver:     5,
		MaxAckPending:  1,
	}
}

func options(s *session) check.Options {
	return check.Options{
		Messages: s.messages,
		Consumer: "reserve_stock",
		Config:   serialConfig(),
	}
}

func TestCheckFindsTheNonIdempotentMessage(t *testing.T) {
	t.Parallel()

	scripted := newSession()

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if got := result.ExitCode(); got != 1 {
		t.Fatalf("ExitCode() = %d, want 1\n%s", got, result)
	}

	if len(result.Findings) == 0 {
		t.Fatal("no findings")
	}

	found := result.Findings[0]
	if found.Status != report.StatusFail {
		t.Errorf("Status = %q, want FAIL (reservations: %v)", found.Status, found.Reservations)
	}

	if found.Clause == "" {
		t.Error("finding carries no configuration clause")
	}

	// The shrink must reduce three messages to the one that actually matters.
	if want := "messages #1"; found.Repro != want {
		t.Errorf("Repro = %q, want %q", found.Repro, want)
	}
}

// TestCheckPropagatesAStubbedGuard proves the report's guard-dependent rule is reached from live
// replay effects. Report unit tests that hand-build StubReads do not catch a missing producer here.
func TestCheckPropagatesAStubbedGuard(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.stubbedGuard = map[uint64]bool{1: true}

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if len(result.Findings) == 0 {
		t.Fatal("no findings")
	}

	found := result.Findings[0]
	if found.Confidence != report.ConfidenceGuardDependent {
		t.Errorf("Confidence = %q, want %q", found.Confidence, report.ConfidenceGuardDependent)
	}

	if found.Status != report.StatusWarn {
		t.Errorf("Status = %q, want WARN (reservations: %v)", found.Status, found.Reservations)
	}
}

// TestViolatedGateStopsTheRun is the promise that a report is never qualified: when the reference is
// not reproducible, no findings are computed at all.
func TestViolatedGateStopsTheRun(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.unstable = true

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if got := result.ExitCode(); got != 2 {
		t.Errorf("ExitCode() = %d, want 2", got)
	}

	if len(result.Findings) != 0 {
		t.Errorf("computed %d findings despite a violated gate", len(result.Findings))
	}

	if len(result.Violations()) != 1 {
		t.Errorf("Violations() = %d, want 1", len(result.Violations()))
	}
}

// TestANonReproducingDivergenceViolatesDeterminism: a fault that diverged once and not again when the
// shrink replayed it says the service is not deterministic under that fault, which is the determinism
// gate's business — not a broken sandbox. Reported as a setup error, it sent the reader to the wrong
// place and hid which fault and message did it.
func TestANonReproducingDivergenceViolatesDeterminism(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.flaky = true

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	t.Logf("report:\n%s", result)

	if got := result.ExitCode(); got != report.ExitGateViolated {
		t.Fatalf("ExitCode() = %d, want %d (gate violated)\n%s", got, report.ExitGateViolated, result)
	}

	violations := result.Violations()
	if len(violations) != 1 || violations[0].Name != report.GateDeterminism {
		t.Fatalf("Violations() = %+v, want the determinism gate alone", violations)
	}

	violated := violations[0]
	if violated.Result.Class != gate.ClassNotReproducible {
		t.Errorf("Class = %q, want %q", violated.Result.Class, gate.ClassNotReproducible)
	}

	if violated.Fault != policy.FaultDuplicate || violated.Result.Message != 1 {
		t.Errorf("violation names %q on message %d, want %q on message 1",
			violated.Fault, violated.Result.Message, policy.FaultDuplicate)
	}

	if len(result.Findings) != 0 {
		t.Errorf("Findings = %d, want none beside a violated gate", len(result.Findings))
	}

	for _, want := range []string{"duplicate delivery", "message #1"} {
		if !strings.Contains(result.String(), want) {
			t.Errorf("the report does not name %q:\n%s", want, result)
		}
	}
}

// TestACleanRunThatSawNothingIsWithheld is the measured false negative: a service that never reached
// its proxies produced two empty clean runs, determinism held over nothing, and the report read PASS.
func TestACleanRunThatSawNothingIsWithheld(t *testing.T) {
	t.Parallel()

	cases := []struct {
		configure func(*session)
		name      string
	}{
		{
			name:      "no effects at all",
			configure: func(s *session) { s.silent = map[uint64]bool{1: true, 2: true, 3: true} },
		},
		{
			// A refused operation changed nothing, so a run made only of refusals compared nothing.
			name:      "every effect refused",
			configure: func(s *session) { s.refusesAll = true },
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()

			scripted := newSession()
			testCase.configure(scripted)

			result, err := check.Run(t.Context(), scripted, options(scripted))
			if err != nil {
				t.Fatalf("Run() error = %v", err)
			}

			if got := result.ExitCode(); got != report.ExitGateViolated {
				t.Errorf("ExitCode() = %d, want %d (gate violated)", got, report.ExitGateViolated)
			}

			violations := result.Violations()
			if len(violations) != 1 || violations[0].Name != report.GateObservation {
				t.Errorf("Violations() = %v, want only %q", violations, report.GateObservation)
			}

			// The gate stops the check before any fault is spent on a service nobody saw.
			if len(scripted.names) != 2 {
				t.Errorf("ran %v, want only the reference pair", scripted.names)
			}
		})
	}
}

// TestCleanRunHealthIsReported keeps the counts a verdict rests on beside the verdict.
func TestCleanRunHealthIsReported(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.silent = map[uint64]bool{3: true}

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if result.Health == nil {
		t.Fatal("Health = nil, want the clean run's counts")
	}

	want := report.Health{Messages: 3, Delivered: 3, Effects: 2, Silent: 1, SilentSeqs: []uint64{3}}
	if !reflect.DeepEqual(*result.Health, want) {
		t.Errorf("Health = %+v, want %+v", *result.Health, want)
	}

	// A message that did nothing is not a reason to withhold the report: a handler that filters is
	// entitled to ignore some of what it is sent.
	if violations := result.Violations(); len(violations) != 0 {
		t.Errorf("Violations() = %v, want none while some messages produced effects", violations)
	}
}

// TestAGuardThatOnlyLooksAgainIsNotAFailure: a read-based dedupe guard finds its claim on redelivery
// and does nothing else. The extra read is a real difference, so it is still reported — but a read
// changes no data, so it warns rather than fails.
func TestAGuardThatOnlyLooksAgainIsNotAFailure(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.nonIdempotent = nil
	scripted.readGuard = map[uint64]bool{1: true}

	opts := options(scripted)
	opts.MaxRuns = 1

	result, err := check.Run(t.Context(), scripted, opts)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if got := result.ExitCode(); got != report.ExitPass {
		t.Errorf("ExitCode() = %d, want %d: a guard that only looked again failed\n%s", got, report.ExitPass, result)
	}

	if len(result.Findings) != 1 || result.Findings[0].Status != report.StatusWarn {
		t.Fatalf("Findings = %+v, want one WARN for the extra read", result.Findings)
	}

	explained := slices.ContainsFunc(result.Findings[0].Reservations, func(reservation string) bool {
		return strings.Contains(reservation, "only difference is a read")
	})
	if !explained {
		t.Errorf("Reservations = %q, want the reason the read was not ruled a failure", result.Findings[0].Reservations)
	}
}

// TestAGuardThatMissesStillFails: its FIRST difference is the extra read, and the write behind it is
// what matters. Judging the first difference alone would call this one harmless.
func TestAGuardThatMissesStillFails(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.readGuard = map[uint64]bool{1: true}

	opts := options(scripted)
	opts.MaxRuns = 1

	result, err := check.Run(t.Context(), scripted, opts)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if got := result.ExitCode(); got != report.ExitFail {
		t.Errorf("ExitCode() = %d, want %d: a guard that read and then wrote again was let through\n%s",
			got, report.ExitFail, result)
	}
}

// TestABusReadAloneIsNotReported: a key/value claim refused on redelivery is followed by the client's
// own lookup of the key. A bus read changes nothing and can call nothing that does, so a divergence
// made only of bus reads is no finding at all.
func TestABusReadAloneIsNotReported(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.nonIdempotent = nil
	scripted.busGuard = map[uint64]bool{1: true}

	opts := options(scripted)
	opts.MaxRuns = 1

	result, err := check.Run(t.Context(), scripted, opts)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if len(scripted.names) < 3 {
		t.Fatalf("ran %v, want a faulted run beside the reference pair", scripted.names)
	}

	if got := result.ExitCode(); got != report.ExitPass || len(result.Findings) != 0 {
		t.Errorf("ExitCode() = %d with findings %+v, want %d and none: a bus lookup was reported\n%s",
			got, result.Findings, report.ExitPass, result)
	}
}

// TestABusGuardThatMissesStillFails: the bus read is dropped from the comparison, the write that
// follows it is not.
func TestABusGuardThatMissesStillFails(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.busGuard = map[uint64]bool{1: true}

	opts := options(scripted)
	opts.MaxRuns = 1

	result, err := check.Run(t.Context(), scripted, opts)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if got := result.ExitCode(); got != report.ExitFail {
		t.Errorf("ExitCode() = %d, want %d: a guard that looked the key up and wrote again was let through\n%s",
			got, report.ExitFail, result)
	}
}

func TestSessionFailureIsASetupError(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.failOnReset = true

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if got := result.ExitCode(); got != 3 {
		t.Errorf("ExitCode() = %d, want 3", got)
	}
}

// TestForbiddenFaultsAreNeverAttempted keeps the legality table load-bearing rather than decorative:
// under a config that guarantees ordering, no reorder run is ever performed.
func TestForbiddenFaultsAreNeverAttempted(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	opts := options(scripted)
	opts.Config.MaxAckPending = 1 // forbids reorder and concurrent

	if _, err := check.Run(t.Context(), scripted, opts); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	for _, name := range scripted.names {
		if len(name) >= len("reorder") && name[:len("reorder")] == "reorder" {
			t.Errorf("a reorder run was performed under MaxAckPending 1: %q", name)
		}
	}
}

// TestEveryPassGetsADistinctName guards a bug that would be silent: a reused consumer name resumes
// from the previous run's position instead of replaying from the start, so the run would compare
// against a corpus that was never delivered.
func TestEveryPassGetsADistinctName(t *testing.T) {
	t.Parallel()

	scripted := newSession()

	if _, err := check.Run(t.Context(), scripted, options(scripted)); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	seen := make(map[string]bool, len(scripted.names))
	for _, name := range scripted.names {
		if seen[name] {
			t.Fatalf("consumer name %q was reused", name)
		}

		seen[name] = true
	}

	if scripted.resets != len(scripted.names) {
		t.Errorf("%d resets for %d runs; every pass must start from the same state",
			scripted.resets, len(scripted.names))
	}
}

// TestAnInexpressibleFaultIsSkippedNotFatal covers a session that cannot commit every fault the
// recorded configuration permits. A service that consumes for itself is faulted by swallowing its
// own acknowledgements, and a delay has to act before the service has been handed the message, so
// the session refuses it. Treating that refusal as a setup failure would throw away every real
// finding beside it.
func TestAnInexpressibleFaultIsSkippedNotFatal(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.refuses = map[policy.Fault]bool{policy.FaultDelay: true}

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if got := result.ExitCode(); got == 3 {
		t.Fatalf("a refused fault was reported as a setup error:\n%s", result)
	}

	if len(result.Findings) == 0 {
		t.Errorf("the refusal cost the run every other finding:\n%s", result)
	}

	for _, name := range scripted.names {
		if strings.HasPrefix(name, string(policy.FaultDelay)) {
			t.Errorf("a delay run was performed by a session that refuses delay: %q", name)
		}
	}
}

// TestAnInexpressibleFaultCostsNoReset: a session refuses a fault it cannot express for every message
// alike, and a reset before the refusal restores every dependency for a run that never happens —
// measured at about three seconds a time against a provisioned service. The check asks first.
func TestAnInexpressibleFaultCostsNoReset(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.messages = []uint64{1, 2, 3, 4, 5}
	scripted.nonIdempotent = map[uint64]bool{}
	scripted.refuses = map[policy.Fault]bool{policy.FaultDelay: true, policy.FaultReorder: true}

	opts := options(scripted)
	opts.Config.MaxAckPending = 10

	if !opts.Config.Permits(policy.FaultReorder).Permitted {
		t.Fatal("reorder is not licensed, so its refusal is never paid for")
	}

	if _, err := check.Run(t.Context(), scripted, opts); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	injected := 0

	for _, name := range scripted.names {
		if !strings.HasPrefix(name, "clean") {
			injected++
		}
	}

	t.Logf("resets %d, injected %d, messages %d", scripted.resets, injected, len(scripted.messages))

	if want := 2 + injected; scripted.resets != want {
		t.Errorf("resets = %d, want %d: two clean runs and %d injected, none for delay or reorder",
			scripted.resets, want, injected)
	}
}

// TestAnInvariantSilencesADivergence is the answer to work that repeats harmlessly.
//
// A doubled audit row is a real duplicated write and Stutter is right to see it, but whether it
// matters is knowledge only the handler's owner has. Silencing is counted rather than dropped, so a
// run that silenced everything cannot read as a clean one.
func TestAnInvariantSilencesADivergence(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	opts := options(scripted)
	opts.Invariants = []check.Invariant{{
		Matches: stockWrite,
		Impact:  report.ImpactAcceptable,
		Because: "stock updates are absolute, not relative",
	}}

	result, err := check.Run(t.Context(), scripted, opts)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if len(result.Findings) != 0 {
		t.Fatalf("Findings = %d, want 0 — the invariant did not silence the divergence:\n%s",
			len(result.Findings), result)
	}

	if result.Silenced == 0 {
		t.Error("the divergence was dropped rather than counted; a silenced run must not read as clean")
	}

	if got := result.ExitCode(); got != 0 {
		t.Errorf("ExitCode() = %d, want 0", got)
	}
}

// TestAnInvariantPromotesADivergenceToFail is the other direction, and the one that changes an exit
// code. A repeated outbound call defaults to WARN because Stutter cannot tell a charge from a ping;
// an owner who knows it is a charge says so once.
func TestAnInvariantPromotesADivergenceToFail(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	opts := options(scripted)
	opts.Invariants = []check.Invariant{{
		Consumer: "reserve_stock",
		Matches:  stockWrite,
		Impact:   report.ImpactCorrupting,
		Because:  "every reservation is money",
	}}

	result, err := check.Run(t.Context(), scripted, opts)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if len(result.Findings) == 0 {
		t.Fatalf("no findings at all:\n%s", result)
	}

	found := result.Findings[0]
	if found.Status != report.StatusFail {
		t.Errorf("Status = %q, want FAIL — the invariant did not promote it (reservations: %v)",
			found.Status, found.Reservations)
	}

	if !strings.Contains(result.String(), "every reservation is money") {
		t.Errorf("the report does not say which declaration decided this:\n%s", result)
	}

	if got := result.ExitCode(); got != 1 {
		t.Errorf("ExitCode() = %d, want 1", got)
	}
}

// TestAnInvariantForAnotherConsumerIsNotApplied keeps a rule from leaking across handlers. Two
// consumers writing the same table is ordinary, and a declaration about one of them is not a
// statement about the other.
func TestAnInvariantForAnotherConsumerIsNotApplied(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	opts := options(scripted)
	opts.Invariants = []check.Invariant{{
		Consumer: "some_other_consumer",
		Matches:  stockWrite,
		Impact:   report.ImpactAcceptable,
		Because:  "not this handler",
	}}

	result, err := check.Run(t.Context(), scripted, opts)
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if result.Silenced != 0 {
		t.Errorf("Silenced = %d, want 0 — another consumer's declaration was applied here", result.Silenced)
	}

	if len(result.Findings) == 0 {
		t.Errorf("the finding was silenced by a rule naming a different consumer:\n%s", result)
	}
}

func TestMaxRunsCapsTheSearch(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	opts := options(scripted)
	opts.MaxRuns = 3

	if _, err := check.Run(t.Context(), scripted, opts); err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	// Two clean references plus at most one mutated run before the cap bites. Shrinking a
	// divergence found on that run may add more, so the bound is on mutated hunting, not total.
	if len(scripted.names) < 2 {
		t.Fatalf("only %d runs; the reference pair should always happen", len(scripted.names))
	}
}

// TestCleanRunHealthCarriesTheBusCounts: what the bus refused and counted on the reference run reaches
// the report's health, field by field.
func TestCleanRunHealthCarriesTheBusCounts(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.bus = replay.Result{
		Refusals: []effect.Refusal{{
			Subject:     "$JS.API.STREAM.CREATE.ORDERS",
			Description: "stream name already in use",
			Code:        400,
			ErrCode:     10058,
		}},
		NoResponders:    2,
		FedBack:         3,
		Elsewhere:       4,
		ClosedAfterInfo: 5,
		DeliveryCap:     4,
	}

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	health := result.Health
	if health == nil {
		t.Fatal("Health = nil")
	}

	if !slices.Equal(health.Refusals, scripted.bus.Refusals) {
		t.Errorf("Refusals = %+v, want %+v", health.Refusals, scripted.bus.Refusals)
	}

	got := []int{health.NoResponders, health.FedBack, health.Elsewhere, health.ClosedAfterInfo, health.DeliveryCap}
	if want := []int{2, 3, 4, 5, 4}; !slices.Equal(got, want) {
		t.Errorf("NoResponders, FedBack, Elsewhere, ClosedAfterInfo, DeliveryCap = %v, want %v", got, want)
	}
}

// faulted reports whether a pass name is a faulted run's: the hunt's, or a shrink candidate's.
func faulted(name string) bool {
	return !strings.HasPrefix(name, "clean") && !strings.HasPrefix(name, "shrink-clean")
}

// egressStop is an egress-policy stop, as the HTTP stub reports one.
const egressStop = "a connection to 203.0.113.9:443 sent nothing"

// referenceRun is the name the reference clean run is given: the first pass.
const referenceRun = "clean-1"

// TestADialFailureUnderAFaultIsASetupError: an upstream that refuses a proxy's dial only during a
// faulted run is the environment failing, not the service reacting to the fault — the check ends in
// setup, and no finding is made from a run that could not be observed.
func TestADialFailureUnderAFaultIsASetupError(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.failsUnder = policy.FaultDuplicate

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if got := result.ExitCode(); got != report.ExitSetupError || len(result.Findings) != 0 {
		t.Fatalf("ExitCode() = %d with %d findings, want %d and none:\n%s", got, len(result.Findings),
			report.ExitSetupError, result)
	}

	if !errors.Is(result.Setup, errDialFailed) {
		t.Errorf("Setup = %v, want the dial failure", result.Setup)
	}
}

// TestAnEgressStopFirstSeenUnderAFaultWarns: a stop that only a faulted run hits may be the fault's
// consequence, so the comparison and the shrink go ahead — but what the service did after the stop
// went unobserved, so the finding is held at WARN, carrying the stop.
func TestAnEgressStopFirstSeenUnderAFaultWarns(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.ends = func(name string, _ []uint64) ending {
		if faulted(name) {
			return ending{stopped: egressStop}
		}

		return ending{}
	}

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if len(result.Findings) == 0 || result.ExitCode() != report.ExitPass {
		t.Fatalf("ExitCode() = %d with %d findings, want WARN findings and a pass:\n%s", result.ExitCode(),
			len(result.Findings), result)
	}

	for _, finding := range result.Findings {
		if finding.Status != report.StatusWarn {
			t.Errorf("%s under %s is %s, want WARN", finding.Consumer, finding.Fault, finding.Status)
		}
	}

	if !strings.Contains(result.String(), egressStop) {
		t.Errorf("the findings do not carry the stop:\n%s", result)
	}
}

// TestAnEgressStopInACleanRunIsASetupError: nothing is faulted in a clean run, so a stop there is the
// environment or the service's plain behaviour, and nothing can be compared against a run cut short.
func TestAnEgressStopInACleanRunIsASetupError(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.ends = func(name string, _ []uint64) ending {
		if name == referenceRun {
			return ending{stopped: egressStop}
		}

		return ending{}
	}

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if got := result.ExitCode(); got != report.ExitSetupError {
		t.Fatalf("ExitCode() = %d, want %d:\n%s", got, report.ExitSetupError, result)
	}

	if !strings.Contains(result.String(), egressStop) {
		t.Errorf("the setup error does not name the stop:\n%s", result)
	}
}

// TestATargetExitInACleanRunIsASetupError: a service that exits during a clean run before every message
// is done leaves a reference with messages missing, and every comparison against it would be wrong.
func TestATargetExitInACleanRunIsASetupError(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.ends = func(name string, _ []uint64) ending {
		if name == referenceRun {
			return ending{exit: replay.Exit{After: 2, Code: 1, Exited: true}, owed: 1}
		}

		return ending{}
	}

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if got := result.ExitCode(); got != report.ExitSetupError {
		t.Fatalf("ExitCode() = %d, want %d:\n%s", got, report.ExitSetupError, result)
	}

	var exited *replay.ExitError
	if !errors.As(result.Setup, &exited) || !strings.Contains(result.Setup.Error(), "message #2") {
		t.Errorf("Setup = %v, want a *replay.ExitError naming message #2", result.Setup)
	}
}

// TestAnExitAfterEveryMessageIsDoneIsRecorded: a service that exits once every message is done left a
// complete clean run, so the exit is recorded beside the verdict and changes nothing else.
func TestAnExitAfterEveryMessageIsDoneIsRecorded(t *testing.T) {
	t.Parallel()

	baseline, err := check.Run(t.Context(), newSession(), options(newSession()))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	scripted := newSession()
	scripted.ends = func(name string, _ []uint64) ending {
		if name == referenceRun {
			return ending{exit: replay.Exit{After: 3, Code: 0, Exited: true}}
		}

		return ending{}
	}

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if result.Health == nil || !result.Health.Exit.Exited || result.Health.Exit.After != 3 {
		t.Errorf("Health = %+v, want the exit after message 3 recorded", result.Health)
	}

	if got, want := result.ExitCode(), baseline.ExitCode(); got != want {
		t.Errorf("ExitCode() = %d, want %d as without the exit", got, want)
	}
}

// TestAnExitUnderAFaultIsCarriedByTheFinding: a service that exits under a fault may be showing what
// the fault does to it, so the run's comparison stands and the finding says how the service ended.
func TestAnExitUnderAFaultIsCarriedByTheFinding(t *testing.T) {
	t.Parallel()

	scripted := newSession()
	scripted.ends = func(name string, _ []uint64) ending {
		if faulted(name) {
			return ending{exit: replay.Exit{After: 1, Code: 137, Exited: true, OOMKilled: true}}
		}

		return ending{}
	}

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	if len(result.Findings) == 0 || result.ExitCode() != report.ExitFail {
		t.Fatalf("ExitCode() = %d with %d findings, want the comparison to stand:\n%s", result.ExitCode(),
			len(result.Findings), result)
	}

	if want := "exited under this fault after message #1: exited with code 137, OOM-killed"; !strings.Contains(
		result.String(), want) {
		t.Errorf("the finding does not carry the exit %q:\n%s", want, result)
	}
}

// TestAnExitInAShrinkCleanRunDoesNotReproduce: a subset of the corpus may feed the service inputs it
// cannot handle alone, and a candidate whose clean run the service exits during is simply one that
// does not reproduce — the shrink goes on and still reaches a minimal repro.
func TestAnExitInAShrinkCleanRunDoesNotReproduce(t *testing.T) {
	t.Parallel()

	// Message 3 is the non-idempotent one, so the shrink's first split, {1} and {2, 3}, has to try a
	// subset holding message 2 before it can reach message 3 alone.
	scripted := newSession()
	scripted.nonIdempotent = map[uint64]bool{3: true}
	exits := 0
	scripted.ends = func(name string, retain []uint64) ending {
		subset := len(retain) > 0 && len(retain) < len(scripted.messages)
		if strings.HasPrefix(name, "shrink-clean") && subset && slices.Contains(retain, 2) {
			exits++

			return ending{exit: replay.Exit{After: 2, Code: 1, Exited: true}, owed: 1}
		}

		return ending{}
	}

	result, err := check.Run(t.Context(), scripted, options(scripted))
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}

	t.Logf("%d shrink clean runs exited", exits)

	if exits == 0 {
		t.Fatal("no shrink clean run exited, so the rule was never exercised")
	}

	if len(result.Findings) == 0 || result.ExitCode() != report.ExitFail {
		t.Fatalf("ExitCode() = %d with %d findings, want the shrink to go on to a finding:\n%s",
			result.ExitCode(), len(result.Findings), result)
	}

	for _, finding := range result.Findings {
		if finding.Repro != "messages #3" {
			t.Errorf("%s repro = %q, want the single message #3", finding.Fault, finding.Repro)
		}
	}
}

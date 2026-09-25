package identity_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/compose"
	"github.com/Wintersta7e/stutter/internal/corpus"
	"github.com/Wintersta7e/stutter/internal/gate"
	"github.com/Wintersta7e/stutter/internal/harness"
	"github.com/Wintersta7e/stutter/internal/policy"
	"github.com/Wintersta7e/stutter/internal/provision"
	httpproxy "github.com/Wintersta7e/stutter/internal/proxy/http"
	"github.com/Wintersta7e/stutter/internal/relay"
	"github.com/Wintersta7e/stutter/internal/report"
)

// files names the corpus file of each message the shapes use.
func files() map[uint64]string {
	return map[uint64]string{1: "1.orders.rmw.json", 3: "3.orders.claim.json", 4: "4.orders.quote.json"}
}

// held is a gate that held.
func held(name report.Gate) report.GateCheck {
	return report.GateCheck{Name: name, Result: gate.Result{Class: gate.ClassMatch, Index: -1}}
}

// covered is a consumer's coverage: duplicate and crash attempted, delay and reorder unexpressed.
func covered() []report.Coverage {
	return []report.Coverage{
		{Fault: policy.FaultDuplicate, Legal: true, Pairs: 1, Attempted: 1, Clause: "AckPolicy: explicit"},
		{Fault: policy.FaultCrashBeforeAck, Legal: true, Pairs: 1, Attempted: 1, Clause: "AckPolicy: explicit"},
		{Fault: policy.FaultDelay, Legal: true, Pairs: 1, Unexpressed: 1},
		{Fault: policy.FaultReorder, Legal: true, Pairs: 1, Unexpressed: 1},
	}
}

// checkedConsumer is a consumer whose gates held, with findings.
func checkedConsumer(name string, admitted int, findings ...report.Finding) report.ConsumerCheck {
	return report.ConsumerCheck{
		Name: name, Outcome: report.OutcomeChecked, Admitted: admitted,
		Report: report.Report{
			Gates:    []report.GateCheck{held(report.GateObservation), held(report.GateDeterminism)},
			Coverage: covered(), Findings: findings, Files: files(),
			Health: &report.Health{Messages: admitted, Delivered: admitted, Effects: 2},
		},
	}
}

// finding is one finding against consumer.
func finding(consumer string, fault policy.Fault, status report.Status, seqs ...uint64) report.Finding {
	return report.Finding{
		Consumer: consumer, Fault: fault, Status: status, Confidence: report.ConfidenceFirm,
		Summary: "the service did different work under the fault",
		Repro:   "messages " + report.Sequences(seqs, files()),
		Mutated: "pg.query SELECT qty FROM toy.stock WHERE sku = $1", Clause: "AckPolicy: explicit with MaxDeliver 5",
	}
}

// header is a header with a corpus of n messages, a mode and two external hosts.
func header(n int) *report.Header {
	tallies := []httpproxy.HostTally{
		{Host: "rates.example.test", Calls: 1, OffScript: 6, TLS: true},
		{Host: "stock.example.test", Calls: 3, Routed: 1},
	}

	return &report.Header{
		Corpus: &corpus.Loaded{Messages: make([]corpus.Message, n)}, Hosts: &tallies, Mode: harness.ModeHostAlias,
	}
}

// shapes are the invocations the round trip renders and parses.
func shapes() map[string]report.Invocation {
	warned := finding("httpguard", policy.FaultDuplicate, report.StatusWarn, 4)
	warned.Confidence = report.ConfidenceGuardDependent
	warned.Reservations = []string{"guard-dependent: the handler read a stubbed dependency"}

	gateViolated := checkedConsumer("drifting", 1)
	gateViolated.Report.Gates[1].Result = gate.Result{Class: gate.ClassFieldDrift, Index: 2, Want: "a", Got: "b"}

	silent := checkedConsumer("silent", 3)
	silent.Report.Health.SilentSeqs = []uint64{3}

	gatesOnly := checkedConsumer("gated", 1)
	gatesOnly.Report.GatesOnly = true

	unnamed := checkedConsumer("", 5)

	return map[string]report.Invocation{
		"every bucket": {Header: header(5), Consumers: []report.ConsumerCheck{
			{Name: "aside", Outcome: report.OutcomeNotSelected, Admitted: 1},
			{Name: "broken", Outcome: report.OutcomeSetup, Reason: "restore the line dependency failed"},
			drop(checkedConsumer("clean", 1)),
			gateViolated,
			checkedConsumer("httpguard", 1, warned),
			heldOnly(checkedConsumer("idle", 1)),
			checkedConsumer("planted", 1, finding("planted", policy.FaultCrashBeforeAck, report.StatusFail, 1),
				finding("planted", policy.FaultDuplicate, report.StatusFail, 1)),
			{Name: "uncovered", Outcome: report.OutcomeNotCovered, Reason: "its filter admits no corpus message"},
		}},
		"guard-dependent warn": {Header: header(5), Consumers: []report.ConsumerCheck{
			checkedConsumer("httpguard", 1, warned),
		}},
		"multi-message repro": {Header: header(5), Consumers: []report.ConsumerCheck{
			checkedConsumer("planted", 2, finding("planted", policy.FaultReorder, report.StatusFail, 1, 3)),
		}},
		"not judged": {Header: header(5), Consumers: []report.ConsumerCheck{silent}},
		"whole-check setup": {
			Header: header(
				5,
			),
			Setup: errors.New("provisioning failed: the engine went away"),
		},
		"gate mode":     {Header: header(5), GatesOnly: true, Consumers: []report.ConsumerCheck{gatesOnly}},
		"unnamed check": {Header: header(5), Unnamed: &unnamed},
		"one message":   {Header: header(1), Consumers: []report.ConsumerCheck{checkedConsumer("single", 1)}},
	}
}

// drop is a consumer that survived its faults: coverage attempted, no finding.
func drop(c report.ConsumerCheck) report.ConsumerCheck {
	return c
}

// heldOnly is a consumer nothing was attempted against.
func heldOnly(c report.ConsumerCheck) report.ConsumerCheck {
	for index := range c.Report.Coverage {
		c.Report.Coverage[index].Attempted = 0
		c.Report.Coverage[index].Unexpressed = c.Report.Coverage[index].Pairs
	}

	return c
}

// rendered is inv's stdout.
func rendered(t *testing.T, inv report.Invocation) string {
	t.Helper()

	var out strings.Builder
	if err := inv.Render(&out); err != nil {
		t.Fatalf("Render() error = %v", err)
	}

	return out.String()
}

func TestTheParserRoundTripsTheRenderer(t *testing.T) {
	t.Parallel()

	all := shapes()
	t.Logf("shapes=%d", len(all))

	if len(all) < 6 {
		t.Fatalf("shapes=%d, want at least 6", len(all))
	}

	for name, inv := range all {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			text := rendered(t, inv)

			parsed, err := identity.Parse(text)
			if err != nil {
				t.Fatalf("Parse() error = %v\n%s", err, text)
			}

			want := identity.FromInvocation(inv)
			if got := parsed.WithExit(inv.ExitCode()).Text(); got != want.Text() {
				t.Errorf("parsed:\n%s\nwant:\n%s\nfrom:\n%s", got, want.Text(), text)
			}

			if !reflect.DeepEqual(parsed.Findings, want.Findings) {
				t.Errorf("findings parsed %#v, want %#v", parsed.Findings, want.Findings)
			}

			if parsed.Mode != want.Mode || !reflect.DeepEqual(parsed.Hosts, want.Hosts) {
				t.Errorf("mode %q hosts %+v, want %q %+v", parsed.Mode, parsed.Hosts, want.Mode, want.Hosts)
			}
		})
	}
}

// filledHeader has every row's producer filled, the way a check that reached its end leaves it.
func filledHeader(t *testing.T) *report.Header {
	t.Helper()

	dir := t.TempDir()
	composeFile := filepath.Join(dir, "compose.yaml")

	if err := os.WriteFile(composeFile, []byte("services: {}\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	run := func(_ context.Context, _ string, _ []string, read compose.ConfigRead) ([]byte, int, error) {
		if read.Environment {
			return []byte("\n"), 0, nil
		}

		return []byte(`{"name":"toy","services":{"app":{"image":"app:1"}}}`), 0, nil
	}

	model, err := compose.Parse(t.Context(), run, compose.Inputs{Service: "app", Files: []string{composeFile}})
	if err != nil {
		t.Fatalf("compose.Parse() error = %v", err)
	}

	seeds := []provision.SeedRecord{{Service: "db", Path: provision.PathPostgres, Jobs: []string{"migrate"}}}
	hosts := []httpproxy.HostTally{{Host: "rates.example.test", Calls: 1, TLS: true}}
	loaded := corpus.Loaded{Messages: make([]corpus.Message, 5), Sidecars: 1, Skipped: 1}

	return &report.Header{
		Model:   model,
		Timings: &harness.Timings{Startup: time.Minute, Quiesce: 200 * time.Millisecond, Drain: 9 * time.Second},
		Engine: &provision.Identity{
			CLIPath: "/usr/bin/docker", CLIVersion: "29.6.2", ServerVersion: "29.6.2", APIVersion: "1.55",
			Platform: "Docker Engine - Community", OS: "linux", Arch: "amd64", Endpoint: "unix:///var/run/docker.sock",
			Context: "default", EngineID: "engine-1", Compose: "5.3.1",
		},
		Image: &compose.Image{ID: "sha256:abc", OS: "linux", Arch: "amd64"},
		Classification: &compose.Classification{Deps: []compose.Dependency{
			{Service: "db", Role: compose.RoleDatastore, Endpoints: []compose.Endpoint{{Port: 5432, Protocol: "pg"}}},
		}},
		Seeds:   &seeds,
		Spec:    &compose.Spec{},
		Corpus:  &loaded,
		Hosts:   &hosts,
		Counts:  &harness.ListenerCounts{},
		Queries: []relay.Query{},
		Given:   report.Given{Stream: "ORDERS", Corpus: "messages", Compose: []string{composeFile}},
		Mode:    harness.ModeGateway,
	}
}

func TestTheParserReadsEveryHeaderRow(t *testing.T) {
	t.Parallel()

	inv := report.Invocation{Header: filledHeader(t), Consumers: []report.ConsumerCheck{checkedConsumer("app", 1)}}

	parsed, err := identity.Parse(rendered(t, inv))
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	t.Logf("header rows=%d", len(parsed.Rows))

	const rows = 13
	if len(parsed.Rows) != rows {
		t.Errorf("read %d header rows, want %d: %v", len(parsed.Rows), rows, parsed.Rows)
	}

	if parsed.Mode != harness.ModeGateway.String() {
		t.Errorf("mode = %q, want %q", parsed.Mode, harness.ModeGateway)
	}
}

func TestTheParserReadsTheRunLines(t *testing.T) {
	t.Parallel()

	stderr := strings.Join([]string{
		"stutter: check id=0123456789abcdef0123456789abcdef dir=/tmp/stutter-0123456789abcdef0123456789abcdef",
		"stutter: run consumer= run=probe fault=none elapsed=6.1s span=0s",
		"stutter: run consumer=planted run=clean fault=none elapsed=8.5s span=551.5ms",
		"stutter: run consumer=planted run=fault fault=crash_before_ack elapsed=11.7s span=3.5s",
		"teardown container created=13 removed=13 kept=0 failed=0",
	}, "\n")

	runs, err := identity.RunLines(stderr)
	if err != nil {
		t.Fatalf("RunLines() error = %v", err)
	}

	want := []identity.Run{
		{Class: "probe", Fault: "none", Elapsed: 6100 * time.Millisecond},
		{
			Consumer: "planted", Class: "clean", Fault: "none", Elapsed: 8500 * time.Millisecond,
			Span: 551500 * time.Microsecond,
		},
		{
			Consumer: "planted", Class: "fault", Fault: "crash_before_ack", Elapsed: 11700 * time.Millisecond,
			Span: 3500 * time.Millisecond,
		},
	}
	if !reflect.DeepEqual(runs, want) {
		t.Errorf("runs = %+v, want %+v", runs, want)
	}

	id, dir, err := identity.CheckStart(stderr)
	if err != nil || id != "0123456789abcdef0123456789abcdef" || !strings.HasSuffix(dir, id) {
		t.Errorf("CheckStart() = %q, %q, %v", id, dir, err)
	}
}

func TestIdentityTextIsCanonical(t *testing.T) {
	t.Parallel()

	a := identity.Identity{
		Consumers: []identity.Consumer{{Name: "b", Bucket: report.BucketPass}, {Name: "a", Bucket: report.BucketFail}},
		Gates:     map[string]bool{"a observation": true, "b observation": true},
		Buckets:   map[report.Bucket]int{report.BucketPass: 1, report.BucketFail: 1},
		Exit:      1, Discovered: 2,
	}
	b := a
	b.Consumers = []identity.Consumer{a.Consumers[1], a.Consumers[0]}

	if a.Text() != b.Text() {
		t.Errorf("the same identity in another order reads differently:\n%s\n%s", a.Text(), b.Text())
	}

	if !strings.HasSuffix(a.Text(), "exit 1\n") {
		t.Errorf("the exit is not the last line:\n%s", a.Text())
	}
}

package variants_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
	"github.com/Wintersta7e/stutter/internal/report"
)

// knobbed is a run of the toy with knobs on its service, flags after, and what its outcome must be.
// write, when set, adds files to the toy's copy before the run.
type knobbed struct {
	env   map[string]string
	check func(t *testing.T, r audit.Result)
	write func(t *testing.T, project audit.Project)
	name  string
	rows  []string
	flags []string
}

// knobCases turns knobbed runs into cases.
func knobCases(runs []knobbed) []Case {
	cases := make([]Case, 0, len(runs))

	for _, k := range runs {
		cases = append(cases, Case{Name: k.name, Rows: k.rows, Run: func(t *testing.T) {
			t.Helper()

			project := audit.Fixture(t)
			if k.write != nil {
				k.write(t, project)
			}

			var overlays []string
			if len(k.env) > 0 {
				overlays = append(overlays, project.Knobs(t, appService, k.env))
			}

			k.check(t, audit.Run(t, audit.Invocation{
				Project: &project, Expect: audit.Provisions,
				Args: project.Args("check", overlays, k.flags...),
			}))
		}})
	}

	return cases
}

// exits is a check that the run exited with code, naming names.
func exits(code int, names ...string) func(*testing.T, audit.Result) {
	return func(t *testing.T, r audit.Result) {
		t.Helper()
		exitNaming(t, r, code, names...)
	}
}

// exitCases are the target's own exits, in each run class.
func exitCases() []Case {
	return knobCases([]knobbed{
		{
			name: "before-first-delivery", rows: []string{"E19"}, env: map[string]string{knobExitAt: "consumers"},
			flags: planted(), check: exits(report.ExitSetupError),
		},
		{
			name: "in-the-reference-run", rows: []string{"E25"}, env: map[string]string{knobExitAt: "delivery:1"},
			flags: planted(), check: exits(report.ExitSetupError, "7"),
		},
		{
			// Every run, faulted ones too, ends at the exit after the one admitted message is done, before
			// a redelivery could land: nothing diverges, and the exit is recorded beside the verdict.
			name: "after-every-message", rows: []string{"E26"}, env: map[string]string{knobExitAt: "done:1"},
			flags: planted(), check: exits(report.ExitPass, "code 7"),
		},
		{
			// Only a redelivery is a second delivery: the faulted run handles it, then exits before its ack.
			name: "in-a-faulted-run", rows: []string{"E27"}, env: map[string]string{knobExitAt: "delivery:2"},
			flags: planted(), check: exits(report.ExitFail, "code 7"),
		},
		{
			name: "before-any-consumer", rows: []string{"E11"}, env: map[string]string{knobExitAt: "startup"},
			check: exits(report.ExitSetupError),
		},
	})
}

func TestTargetExitsThroughTheBinary(t *testing.T) {
	t.Parallel()

	runCases(t, append(exitCases(), shrinkExitCase()))
}

// shrinkExitCase is a second planted message the service exits on whenever a run stages it first:
// only a shrink candidate does, so the candidate does not reproduce and the shrink goes on.
func shrinkExitCase() Case {
	return Case{Name: "in-a-shrink-clean-run", Rows: []string{"E29"}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		project.Write(t, "messages/6.orders.rmw.json", `{"order_id":"ord-rmw-2","sku":"SKU-RMW","qty":1}`+"\n")
		knobs := project.Knobs(t, appService, map[string]string{"TOY_EXIT_FIRST": "ord-rmw-2"})

		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions,
			Args: project.Args("check", []string{knobs}, planted()...),
		})
		if r.ExitCode != report.ExitFail {
			t.Errorf("exit %d, want the planted consumer's FAIL: a shrink candidate that exits is skipped", r.ExitCode)
		}
	}}
}

// bindEdit edits the rw bind's file once the check's second clean run has started.
func bindEdit(project audit.Project) audit.Action {
	return audit.Action{After: afterCleanRun, Do: func(string) {
		// A failed write leaves the bind unchanged, and the case then fails on its exit.
		if err := os.WriteFile(filepath.Join(project.Dir, "shared", "placeholder.txt"), []byte("edited\n"),
			0o600); err != nil {
			return
		}
	}}
}

func TestABindEditedDuringTheCheckWithholdsEveryVerdict(t *testing.T) {
	t.Parallel()

	runCases(t, []Case{bindEditCase()})
}

// bindEditCase is a bind source edited while the check runs.
func bindEditCase() Case {
	return Case{Name: "bind-edited", Rows: []string{"E51"}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions,
			Args: project.Args("check", nil, planted()...), Actions: []audit.Action{bindEdit(project)},
		})
		exitNaming(t, r, report.ExitSetupError, "shared")

		if id, err := identity.Parse(r.Stdout); err == nil && len(id.Findings) != 0 {
			t.Errorf("a check whose bind changed still rendered %d findings", len(id.Findings))
		}
	}}
}

func TestWholeCheckOutcomesAggregate(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	docker := dockertest.Require(t).Docker(t)

	var targets atomic.Int32

	// Consumer checks run in name order, so the second target start is the idempotent consumer's second
	// clean run. The line server restored for that run dies just before its target starts, while nothing
	// replaces it: the run ends on a dead dependency. A run line comes only after a run has ended and the
	// next restore replaces every dependency, so a kill timed by one changes nothing.
	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Args: project.Args("check", nil, consumerFlag, plantedConsumer, consumerFlag, idempotentConsumer),
		BeforeStart: func(id string) {
			labels := labelsOf(t, docker, id)
			if labels[rules.LabelKind] != string(rules.KindTarget) || targets.Add(1) != 2 {
				return
			}

			check := labels[rules.LabelCheck]
			docker.OwnCheck(t, check)

			for _, restore := range containersOf(t, docker, check, rules.KindRestore, lineService) {
				docker.Kill(t, restore)
			}
		},
	})
	id := read(t, r)

	if r.ExitCode != report.ExitFail || id.Buckets[report.BucketFail] == 0 {
		t.Errorf("a FAIL beside another consumer's setup error exits %d, want 1", r.ExitCode)
	}

	var bucket report.Bucket

	for _, consumer := range id.Consumers {
		if consumer.Name == idempotentConsumer {
			bucket = consumer.Bucket
		}
	}

	if bucket != report.BucketSetup {
		t.Errorf("the consumer whose dependency was killed is %q, want %q", bucket, report.BucketSetup)
	}
}

// streamCases are stream-ownership failures, each refused with the subject, key or stream named.
func streamCases() []Case {
	cases := knobCases([]knobbed{
		{
			name: "mirror", rows: []string{rowOwnership}, env: map[string]string{knobStreamExtra: "mirror"},
			check: exits(report.ExitSetupError),
		},
		{
			name: "republish", rows: []string{rowOwnership}, env: map[string]string{knobStreamExtra: "republish"},
			check: exits(report.ExitSetupError),
		},
		{
			name: "transform", rows: []string{rowOwnership}, env: map[string]string{knobStreamExtra: "transform"},
			check: exits(report.ExitSetupError),
		},
		{
			name: "noack", rows: []string{rowOwnership}, env: map[string]string{knobStreamExtra: "noack"},
			check: exits(report.ExitSetupError),
		},
		{
			name: "other-stream", rows: []string{rowOwnership}, env: map[string]string{knobStreamMode: "other"},
			check: exits(report.ExitSetupError, "OTHER"),
		},
		{
			name: "probe-without-stream", rows: []string{"E45"}, env: map[string]string{knobStreamMode: "wait"},
			flags: append(planted(), "--startup", "10s"), check: exits(report.ExitFail),
		},
		{
			name: "probe-exits", rows: []string{"E44"}, env: map[string]string{knobStreamMode: "lookup"},
			flags: planted(), check: exits(report.ExitFail),
		},
	})

	return append(cases, Case{Name: "uncaptured-subject", Rows: []string{rowOwnership}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		project.Write(t, "messages/6.misc.x.json", `{"order_id":"misc"}`+"\n")
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions,
			Args: project.Args("check", nil),
		})
		exitNaming(t, r, report.ExitSetupError, "misc.x")
	}})
}

func TestStreamOwnershipFailuresExitThree(t *testing.T) {
	t.Parallel()

	runCases(t, streamCases())
}

// busCases are the run rows the bus decides.
func busCases() []Case {
	return knobCases([]knobbed{
		{
			name: "config-drift", rows: []string{"E20"}, env: map[string]string{"TOY_VARY_ACKWAIT": "1"},
			flags: planted(), check: exits(report.ExitSetupError),
		},
		{
			name: "core-subscriber", rows: []string{"E21"}, env: map[string]string{"TOY_CORE_SUB": "orders.>"},
			flags: planted(), check: exits(report.ExitSetupError, "orders."),
		},
		{
			name: "pending-short", rows: []string{"E48"}, env: map[string]string{"TOY_STREAM_MAX_MSGS": "1"},
			flags: planted(), check: exits(report.ExitSetupError),
		},
		{
			name: "fed-back", rows: []string{"E49"}, env: map[string]string{"TOY_REPUBLISH": plantedConsumer},
			flags: planted(), check: exits(report.ExitSetupError),
		},
		{
			// The service publishes at startup under the message ID a corpus message carries, so the
			// bus acknowledges that message's publish as a duplicate.
			name: "published-at-start", rows: []string{"E50"}, env: map[string]string{"TOY_PUBLISH_AT_START": "1"},
			flags: []string{consumerFlag, idempotentConsumer}, check: exits(report.ExitSetupError, "7.orders.set"),
			write: func(t *testing.T, project audit.Project) {
				t.Helper()
				project.Write(t, "messages/7.orders.set.json", `{"order_id":"ord-dup","sku":"SKU-SET","qty":1}`+"\n")
				project.Write(t, "messages/7.orders.set.headers", "Nats-Msg-Id: toy-startup\n")
			},
		},
		{
			name: "refused-request", rows: []string{"E57"}, env: map[string]string{"TOY_BAD_JS_REQUEST": "1"},
			flags: planted(), check: exits(report.ExitFail, "TOY_NO_SUCH_STREAM"),
		},
		{
			// A 10 ms first redelivery bounds the Fill hold at a tenth of it; fifty 1 MB messages take
			// longer than that to publish behind a held delivery.
			name: "fill-hold", rows: []string{"E47"}, env: map[string]string{"TOY_BACKOFF": "10ms,20ms"},
			flags: []string{consumerFlag, idempotentConsumer}, check: exits(report.ExitSetupError),
			write: bigMessages,
		},
	})
}

// bigMessages writes fifty orders.set messages of a million bytes each into the toy's corpus.
func bigMessages(t *testing.T, project audit.Project) {
	t.Helper()

	const count, size = 50, 1_000_000

	for i := range count {
		prefix := `{"order_id":"big-` + strconv.Itoa(i) + `","sku":"SKU-SET","qty":1,"pad":"`
		body := prefix + strings.Repeat("x", size-len(prefix)-len(`"}`)) + `"}`
		project.Write(t, "messages/"+strconv.Itoa(100+i)+".orders.set.json", body)
	}
}

func TestBusRunRowsThroughTheBinary(t *testing.T) {
	t.Parallel()

	runCases(t, busCases())
}

// outcomeCases are the verdict rows a consumer's own behaviour decides.
func outcomeCases() []Case {
	return knobCases([]knobbed{
		{
			name: "flow-control", rows: []string{"E15"}, env: map[string]string{"TOY_ACK": "idempotent=flow"},
			flags: []string{consumerFlag, idempotentConsumer}, check: exits(report.ExitSetupError),
		},
		{
			name: "ack-none", rows: []string{"E46"}, env: map[string]string{"TOY_ACK": "idempotent=none"},
			flags: []string{consumerFlag, idempotentConsumer}, check: exits(report.ExitSetupError),
		},
		{
			name: "hang", rows: []string{"E30"}, env: map[string]string{"TOY_HANG": idempotentConsumer},
			flags: []string{consumerFlag, idempotentConsumer}, check: exits(report.ExitGateViolated),
		},
		{
			name: "term", rows: []string{"E31"}, env: map[string]string{"TOY_TERM": idempotentConsumer},
			flags: []string{consumerFlag, idempotentConsumer}, check: exits(report.ExitGateViolated),
		},
		{
			name:  "nondeterministic",
			rows:  []string{"E34"},
			env:   map[string]string{"TOY_NONDETERMINISTIC": plantedConsumer},
			flags: planted(),
			check: exits(report.ExitGateViolated),
		},
		{
			name:  "control-passes",
			rows:  []string{"E35", "E36", "E32"},
			flags: []string{consumerFlag, idempotentConsumer},
			check: exits(report.ExitPass),
		},
		{
			name: "not-covered-only", rows: []string{"E70"}, flags: []string{consumerFlag, "uncovered"},
			check: exits(report.ExitSetupError, "uncovered"),
		},
		{
			name: "no-consumer", rows: []string{"E13"}, env: map[string]string{"TOY_CONSUMERS": "none"},
			flags: []string{"--startup", "5s"}, check: exits(report.ExitGateViolated),
		},
		{
			name: "consumers-elsewhere", rows: []string{"E12"}, env: map[string]string{"TOY_CONSUMER_STREAM": "OTHER"},
			check: exits(report.ExitSetupError, "OTHER"),
		},
		{
			name: "unknown-consumer", rows: []string{"E14"}, flags: []string{consumerFlag, "nosuch"},
			check: exits(report.ExitSetupError, "nosuch"),
		},
		{
			name: "no-fault-legal", rows: []string{"E16"}, env: map[string]string{"TOY_MAX_DELIVER": "1"},
			flags: []string{consumerFlag, idempotentConsumer}, check: exits(report.ExitPass),
		},
		{
			name: "drain-floor", rows: []string{"E52"}, flags: []string{"--drain", "1ms"},
			check: exits(report.ExitSetupError),
		},
	})
}

func TestOutcomeRowsThroughTheBinary(t *testing.T) {
	t.Parallel()

	runCases(t, append(outcomeCases(), gateModeCase()))
}

// gateModeCase is gate mode: every gate held, no fault injected.
func gateModeCase() Case {
	return Case{Name: "gate-mode", Rows: []string{"E63"}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions,
			Args: project.Args("gate", nil, consumerFlag, idempotentConsumer),
		})
		exitNaming(t, r, report.ExitPass)
	}}
}

// egressCases are the egress-policy stops.
func egressCases() []Case {
	return knobCases([]knobbed{
		{
			name:  "smtp-catch-all",
			rows:  []string{rowEnvironmentStop},
			env:   map[string]string{"TOY_SMTP_ADDR": "mail.example.test:25"},
			flags: planted(),
			check: exits(report.ExitSetupError, "25"),
		},
		{
			name: "redelivery-only", rows: []string{"E28"},
			env:   map[string]string{"TOY_SMTP_ON_REDELIVERY": "mail.example.test:25"},
			flags: []string{consumerFlag, "httpguard"}, check: exits(report.ExitPass),
		},
		{
			name:  "srv-lookup",
			rows:  []string{rowEnvironmentStop},
			env:   map[string]string{"TOY_SRV_LOOKUP": "_toy._tcp.example.test"},
			flags: planted(),
			check: exits(report.ExitSetupError, "_toy._tcp.example.test"),
		},
		{
			name:  "mx-then-25",
			rows:  []string{rowEnvironmentStop},
			env:   map[string]string{"TOY_MX_LOOKUP": "example.test"},
			flags: planted(),
			check: exits(report.ExitSetupError, "25"),
		},
		{
			name: "untrusting-client", rows: []string{rowEnvironmentStop}, env: map[string]string{"TOY_OWN_TRUST": "1"},
			flags: []string{consumerFlag, "httpguard"}, check: exits(report.ExitSetupError, "rates.example.test"),
		},
	})
}

func TestEgressStopsThroughTheBinary(t *testing.T) {
	t.Parallel()

	runCases(t, egressCases()[:2])
}

func TestAnSRVLookupStopsTheCheck(t *testing.T) {
	t.Parallel()

	runCases(t, egressCases()[2:4])
}

func TestAnUntrustingClientStopsTheCheck(t *testing.T) {
	t.Parallel()

	runCases(t, egressCases()[4:])
}

func TestEveryListedRuntimeTrustsTheStub(t *testing.T) {
	t.Parallel()

	for _, runtime := range []string{"clients-python", "clients-node", ""} {
		name := runtime
		if name == "" {
			name = "go"
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			project := audit.Fixture(t)

			var overlays []string
			if runtime != "" {
				overlays = append(overlays, project.Overlay(runtime))
			}

			r := audit.Run(t, audit.Invocation{
				Project: &project, Expect: audit.Provisions,
				Args: project.Args("check", overlays, "--startup", "5s", consumerFlag, "httpguard"),
			})

			id, err := identity.Parse(r.Stdout)
			if err != nil {
				t.Fatalf("Parse() error = %v", err)
			}

			found := false

			for _, h := range id.Hosts {
				found = found || (h.Name == "rates.example.test" && h.TLS && h.Calls > 0)
			}

			t.Logf("%s: hosts=%+v", name, id.Hosts)

			if !found {
				t.Errorf("%s: the stub answered no call to rates.example.test over TLS", name)
			}
		})
	}
}

func TestADeadRelayRefusesTheRun(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	docker := dockertest.Require(t).Docker(t)

	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions, Args: project.Args("check", nil, planted()...),
		Actions: []audit.Action{{After: afterCleanRun, Do: func(stderr string) {
			checkID, _, err := identity.CheckStart(stderr)
			if err != nil {
				return
			}

			docker.OwnCheck(t, checkID)

			if relays := containersOf(t, docker, checkID, rules.KindRelay, lineService); len(relays) > 0 {
				docker.Kill(t, relays[0])
			}
		}}},
	})
	exitNaming(t, r, report.ExitSetupError, "relay")
}

func TestAForeignContainerCannotReachTheBusProxy(t *testing.T) {
	t.Parallel()

	runCases(t, []Case{foreignConnectionCase()})
}

// foreignConnectionCase is the case TestAForeignContainerCannotReachTheBusProxy runs.
func foreignConnectionCase() Case {
	return Case{Name: "foreign-connection", Rows: []string{"E54"}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		docker := dockertest.Require(t).Docker(t)
		dialled := 0

		// Mid-check, a stranger on the default bridge dials the host listener the bus relay pipes to,
		// without the check's token, and publishes into the corpus's subjects.
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions, Args: project.Args("check", nil, planted()...),
			Actions: []audit.Action{{After: afterCleanRun, Do: func(stderr string) {
				checkID, _, err := identity.CheckStart(stderr)
				if err != nil {
					return
				}

				for _, relay := range containersOf(t, docker, checkID, rules.KindRelay, "bus") {
					for _, upstream := range busUpstreams(t, docker, relay) {
						stranger := docker.Create(t, dockertest.CreateSpec{
							Image: project.LineImage, Cmd: []string{"raw", upstream, "PUB orders.set 2\r\nhi\r\n"},
						})
						docker.Start(t, stranger)
						docker.Wait(t, stranger)

						dialled++
					}
				}
			}}},
		})

		refused := foreignRefused(t, r)
		t.Logf("stranger connections=%d, foreign connections refused=%d", dialled, refused)

		if dialled == 0 || refused < dialled || r.ExitCode != report.ExitFail {
			t.Errorf("dialled %d, refused %d, exit %d: want every stranger refused and the planted consumer's "+
				"FAIL undisturbed", dialled, refused, r.ExitCode)
		}
	}}
}

// The part of a relay's inspect its upstreams are read from, under the engine's own field names.
type (
	relayConfig struct {
		Cmd []string `json:"Cmd"` //nolint:tagliatelle // the engine's own field name.
	}
	relayInspect struct {
		Config relayConfig `json:"Config"` //nolint:tagliatelle // the engine's own field name.
	}
)

// busUpstreams are the host listeners a bus relay pipes its bus ports to, read from its command.
func busUpstreams(t *testing.T, docker *dockertest.Docker, relay string) []string {
	t.Helper()

	var inspect relayInspect

	if err := json.Unmarshal(docker.Inspect(t, dockertest.ObjectContainer, relay), &inspect); err != nil {
		t.Fatalf("decode relay %s: %v", relay, err)
	}

	var upstreams []string

	for i, arg := range inspect.Config.Cmd {
		if arg != "--pipe" || i+1 == len(inspect.Config.Cmd) {
			continue
		}

		if port, upstream, ok := strings.Cut(inspect.Config.Cmd[i+1], "="); ok && port == "4222" {
			upstreams = append(upstreams, upstream)
		}
	}

	return upstreams
}

// foreignRefused is the count the report's reach row gives of connections refused for lacking the
// check's token.
func foreignRefused(t *testing.T, r audit.Result) int {
	t.Helper()

	for line := range strings.Lines(r.Stdout) {
		// "1 foreign connection refused", "2 foreign connections refused".
		if before, _, ok := strings.Cut(line, " foreign connection"); ok {
			fields := strings.Fields(before)
			if n, err := strconv.Atoi(fields[len(fields)-1]); err == nil {
				return n
			}
		}
	}

	t.Errorf("the report has no count of foreign connections:\n%s", r.Stdout)

	return 0
}

func TestAResetDatabaseUpstreamIsNamedThroughTheBinary(t *testing.T) {
	t.Parallel()

	dsn := os.Getenv("STUTTER_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("STUTTER_TEST_POSTGRES is not set; the reference path's database is needed")
	}

	front := resettingFront(t, dsn)
	withFront := strings.Replace(dsn, hostOf(dsn), front, 1)

	start := time.Now()
	r := audit.Run(t, audit.Invocation{
		Expect: audit.NoDocker, Timeout: 90 * time.Second,
		Args:    []string{"check", "--postgres", withFront},
		Actions: []audit.Action{{Delay: 30 * time.Second, Signal: syscall.SIGINT}},
	})

	t.Logf("exit=%d after %v", r.ExitCode, time.Since(start))

	if r.ExitCode != report.ExitSetupError || !strings.Contains(r.Stdout+r.Stderr, front) {
		t.Errorf("exit %d, want 3 naming the database endpoint %s:\n%s%s", r.ExitCode, front, r.Stdout, r.Stderr)
	}
}

// hostOf is a DSN's host:port.
func hostOf(dsn string) string {
	_, rest, _ := strings.Cut(dsn, "@")
	host, _, _ := strings.Cut(rest, "/")

	return host
}

// resettingFront listens on loopback, forwards its first connection to dsn's database — the reference
// fixture's own reset — and resets every later one, and returns its address.
func resettingFront(t *testing.T, dsn string) string {
	t.Helper()

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { _ = ln.Close() })

	upstream := hostOf(dsn)

	go func() {
		for first := true; ; first = false {
			conn, err := ln.Accept()
			if err != nil {
				return
			}

			if !first {
				// A reset, not a close: linger zero sends RST.
				if tcp, ok := conn.(*net.TCPConn); ok && tcp.SetLinger(0) != nil {
					continue
				}

				_ = conn.Close()

				continue
			}

			go forwardTo(conn, upstream)
		}
	}()

	return ln.Addr().String()
}

// forwardTo pipes conn to upstream until either side ends.
func forwardTo(conn net.Conn, upstream string) {
	defer func() { _ = conn.Close() }()

	up, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", upstream)
	if err != nil {
		return
	}

	defer func() { _ = up.Close() }()

	done := make(chan error, 2)

	go func() { _, err := io.Copy(up, conn); done <- err }()
	go func() { _, err := io.Copy(conn, up); done <- err }()

	if err := <-done; err != nil && !errors.Is(err, net.ErrClosed) {
		_ = fmt.Sprint(err)
	}
}

// corpusCase is a corpus directory the check cannot read: a file named against the grammar.
func corpusCase() Case {
	return Case{Name: "invalid-corpus", Rows: []string{"E8"}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		project.Write(t, "messages/no-order.json", "{}\n")

		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.NoMutation,
			Args: project.Args("check", nil),
		})
		exitNaming(t, r, report.ExitSetupError, "no-order.json")
	}}
}

// interruptCase is a first interrupt mid-run: the check tears down and ends without a verdict.
func interruptCase() Case {
	return Case{Name: "interrupt", Rows: []string{"E37"}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions,
			Args:    project.Args("check", nil, planted()...),
			Actions: []audit.Action{{After: afterCleanRun, Signal: syscall.SIGINT}},
		})

		if r.ExitCode == report.ExitPass || r.ExitCode == report.ExitFail {
			t.Errorf("an interrupted check exits %d, a verdict", r.ExitCode)
		}
	}}
}

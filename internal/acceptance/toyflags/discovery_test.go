package toyflags_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/corpus"
	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
	"github.com/Wintersta7e/stutter/internal/report"
)

// kept runs a check with --keep, then cleans it, and returns the kept check's result and what its
// bus store held: every stream's subjects and every consumer on the corpus stream.
func kept(t *testing.T, project audit.Project, overlays []string, extra ...string) (audit.Result, storeRead) {
	t.Helper()

	r := audit.Run(t, audit.Invocation{
		Project: &project, Keep: true, Expect: audit.Provisions,
		Args: project.Args("check", overlays, append(extra, "--keep")...),
	})

	store := readStore(t, liveStore(t, filepath.Join(r.PrivateDir, "bus", "store")))

	cleaned := audit.Run(t, audit.Invocation{
		Args: []string{"clean", "--check", r.CheckID}, StateDir: r.StateDir,
		Adopt: []string{r.CheckID}, Expect: audit.Provisions,
	})
	if cleaned.ExitCode != 0 {
		t.Errorf("clean --check %s exits %d:\n%s", r.CheckID, cleaned.ExitCode, cleaned.Stderr)
	}

	return r, store
}

// liveStore is the one directory inside a kept store directory that the bus last ran from. The bus
// runs from a "boot-<N>" directory inside the store it was opened on and moves a stopped one aside
// before the next run, so a check's many restores leave exactly one: a second is a retired store left
// behind, disk that grows with every run.
func liveStore(t *testing.T, dir string) string {
	t.Helper()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read the kept store %s: %v", dir, err)
	}

	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}

	if len(entries) != 1 || !entries[0].IsDir() || !strings.HasPrefix(names[0], "boot-") {
		t.Fatalf("the kept store %s holds %v, want exactly one boot-<N> directory", dir, names)
	}

	t.Logf("the kept store holds %v", names)

	return filepath.Join(dir, names[0])
}

// storeRead is what a kept bus store held.
type storeRead struct {
	subjects  map[string][]string
	consumers []string
}

// readStore opens a copy of a kept bus store with a server of the test's own and reads it.
func readStore(t *testing.T, dir string) storeRead {
	t.Helper()

	copyDir := t.TempDir()
	if err := os.CopyFS(copyDir, os.DirFS(dir)); err != nil {
		t.Fatalf("copy the kept store %s: %v", dir, err)
	}

	bus, err := server.NewServer(&server.Options{
		Host: "127.0.0.1", Port: server.RANDOM_PORT, JetStream: true, StoreDir: copyDir, NoLog: true, NoSigs: true,
	})
	if err != nil {
		t.Fatalf("open the kept store: %v", err)
	}

	bus.Start()

	t.Cleanup(func() {
		bus.Shutdown()
		bus.WaitForShutdown()
	})

	if !bus.ReadyForConnections(10 * time.Second) {
		t.Fatal("the server over the kept store never became ready")
	}

	conn, err := nats.Connect(bus.ClientURL())
	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(conn.Close)

	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}

	read := storeRead{subjects: map[string][]string{}}

	for info := range js.ListStreams(t.Context()).Info() {
		read.subjects[info.Config.Name] = info.Config.Subjects
	}

	if stream, err := js.Stream(t.Context(), "ORDERS"); err == nil {
		for info := range stream.ListConsumers(t.Context()).Info() {
			read.consumers = append(read.consumers, info.Name)
		}
	}

	slices.Sort(read.consumers)

	return read
}

// corpusSubjects are the distinct subjects of the toy's corpus.
func corpusSubjects(t *testing.T, project audit.Project) []string {
	t.Helper()

	loaded, err := corpus.LoadDir(project.Messages)
	if err != nil {
		t.Fatal(err)
	}

	var subjects []string

	for _, m := range loaded.Messages {
		if !slices.Contains(subjects, m.Subject) {
			subjects = append(subjects, m.Subject)
		}
	}

	slices.Sort(subjects)

	return subjects
}

// probeCreates counts the probe start's containers the recorder saw created.
func probeCreates(r audit.Result) int {
	n := 0

	for _, c := range r.Recorder.Calls() {
		if c.Kind == string(rules.KindProbe) {
			n++
		}
	}

	return n
}

func TestStreamOwnershipThroughTheBinary(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		env     map[string]string
		overlay string
		probe   bool
		// corpus: the stream Stutter creates captures the corpus's own subjects, not the toy's wildcard.
		corpus bool
	}{
		"service-owned": {probe: true},
		"job-owned":     {overlay: "job-creates-stream"},
		"stutter-owned": {env: map[string]string{"TOY_STREAM_MODE": "lookup"}, probe: true, corpus: true},
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			project := audit.Fixture(t)

			var overlays []string
			if c.overlay != "" {
				overlays = append(overlays, project.Overlay(c.overlay))
			}

			if c.env != nil {
				overlays = append(overlays, project.Knobs(t, "app", c.env))
			}

			r, store := kept(t, project, overlays, "--consumer", planted)

			want := []string{"orders.>"}
			if c.corpus {
				want = corpusSubjects(t, project)
			}

			if got := store.subjects["ORDERS"]; !slices.Equal(got, want) {
				t.Errorf("the kept store's ORDERS captures %v, want %v", got, want)
			}

			if strings.Contains(r.Stdout, "10058") {
				t.Error("the bus refused a stream create as already in use")
			}

			t.Logf("probe creates=%d", probeCreates(r))

			if !c.probe && probeCreates(r) != 0 {
				t.Errorf("a stream a job created still took %d probe-start containers", probeCreates(r))
			}
		})
	}
}

func TestProbeStartOwnershipThroughTheBinary(t *testing.T) {
	t.Parallel()

	cases := map[string]struct {
		env    map[string]string
		starts int
	}{
		"doubles": {starts: 1},
		"exits-10059": {
			env:    map[string]string{"TOY_STREAM_MODE": "lookup", "TOY_CONSUMERS": planted + "," + idempotent},
			starts: 2,
		},
		"late-first-request": {env: map[string]string{"TOY_FIRST_BUS_DELAY": "2s"}, starts: 1},
		"name-only":          {env: map[string]string{"TOY_NAME_ONLY": planted}, starts: 2},
	}

	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			r := toyRun(t, "check", c.env, "--consumer", planted)
			before := runsBeforeClean(t, r.Stderr)

			for _, run := range before {
				t.Logf("start %s elapsed=%v", run.Class, run.Elapsed)
			}

			// Every start of the service before its first run: the probe start's, discovery's, and a
			// second look at a name no durable holds. Only the engine sees them all.
			starts := 0
			for _, kind := range []rules.Kind{rules.KindProbe, rules.KindDiscovery} {
				starts += len(r.Recorder.InspectsOf(string(kind), dockertest.PhaseStart))
			}

			t.Logf("service starts before the first run=%d", starts)

			if starts != c.starts {
				t.Errorf("%d starts before the first run, want %d", starts, c.starts)
			}

			if r.ExitCode != report.ExitFail {
				t.Errorf("exit %d, want 1: the planted consumer fails\n%s", r.ExitCode, r.Stdout)
			}
		})
	}
}

func TestDiscoveryThroughTheBinary(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	r, store := kept(t, project, nil, "--consumer", planted)
	id := read(t, r)

	discovered := make([]string, 0, len(id.Consumers))
	for _, c := range id.Consumers {
		discovered = append(discovered, c.Name)
	}

	slices.Sort(discovered)
	t.Logf("discovered=%d kept store consumers=%d", len(discovered), len(store.consumers))

	if len(discovered) == 0 || !slices.Equal(discovered, store.consumers) {
		t.Errorf("discovered %v, the kept store holds %v", discovered, store.consumers)
	}

	for _, f := range id.Findings {
		if !strings.Contains(f.Clause, "MaxDeliver 5") {
			t.Errorf("%s %s's clause does not quote the discovered MaxDeliver: %q", f.Consumer, f.Fault, f.Clause)
		}
	}

	other := toyRun(t, "check", map[string]string{"TOY_CONSUMER_STREAM": "OTHER"})
	for name, c := range map[string]struct {
		r    audit.Result
		exit int
	}{
		"consumers on another stream": {other, report.ExitSetupError},
		"no consumer":                 {none(t), report.ExitGateViolated},
		"no fault legal":              {held(t), report.ExitPass},
	} {
		if c.r.ExitCode != c.exit {
			t.Errorf("%s exits %d, want %d", name, c.r.ExitCode, c.exit)
		}
	}

	if !strings.Contains(other.Stdout+other.Stderr, "OTHER") {
		t.Errorf("consumers on another stream: the refusal does not name it:\n%s", other.Stdout)
	}

	if nosuch := nosuch(t); nosuch.ExitCode != report.ExitSetupError || !namesAll(nosuch.Stdout, allConsumers()) {
		t.Errorf("--consumer nosuch exits %d, want 3 naming all six", nosuch.ExitCode)
	}
}

func TestDiscoveryNeverCommitsTheScriptThroughTheBinary(t *testing.T) {
	t.Parallel()

	all := gateAllRun.Do(t, func(t *testing.T) audit.Result {
		t.Helper()

		return toyRun(t, "gate", nil)
	})

	for name, r := range map[string]audit.Result{"gate --consumer " + httpguard: gateOne(t), "gate": all} {
		id := read(t, r)

		if r.ExitCode != report.ExitPass || id.Buckets[report.BucketPass] != 0 {
			t.Errorf("%s: exit %d, %d passed; want 0 and none passed", name, r.ExitCode, id.Buckets[report.BucketPass])
		}

		for _, h := range id.Hosts {
			if h.OffScript != 0 {
				t.Errorf("%s: %s answered %d calls off the script a clean run drains", name, h.Name, h.OffScript)
			}
		}

		checked := 0

		for _, c := range id.Consumers {
			if c.Bucket == report.BucketHeld {
				checked++
			}
		}

		// The host tally counts the run that captured the script: one start per checked consumer, and the
		// service announces every start to the registry once.
		registry, _ := hostLine(id, "registry.example.test")
		t.Logf("%s: consumers held=%d registry calls=%d", name, checked, registry.Calls)

		if checked == 0 || registry.Calls != checked {
			t.Errorf("%s: registry calls %d, want one per checked consumer's capture run: %d", name, registry.Calls,
				checked)
		}
	}
}

package variants_test

import (
	"bytes"
	"cmp"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/effect"
	"github.com/Wintersta7e/stutter/internal/harness"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
	"github.com/Wintersta7e/stutter/internal/report"
	"github.com/Wintersta7e/stutter/internal/toyservice/line"
)

// linePort is where the line dependency listens.
const linePort = 7000

// labelledConfig and labelled are the part of a container inspect these tests read: its labels.
type (
	labelledConfig struct {
		Labels map[string]string `json:"Labels"` //nolint:tagliatelle // the engine's own field name.
	}
	labelled struct {
		Config labelledConfig `json:"Config"` //nolint:tagliatelle // the engine's own field name.
	}
)

// labelsOf reads a container's labels, or nil when the engine no longer holds it.
func labelsOf(t *testing.T, docker *dockertest.Docker, id string) map[string]string {
	t.Helper()

	raw := docker.Inspect(t, dockertest.ObjectContainer, id)
	if raw == nil {
		return nil
	}

	var c labelled
	if err := json.Unmarshal(raw, &c); err != nil {
		t.Errorf("decode %s: %v", id, err)

		return nil
	}

	return c.Config.Labels
}

// containersOf are a check's containers of kind serving service, as the engine holds them now.
func containersOf(t *testing.T, docker *dockertest.Docker, checkID string, kind rules.Kind, service string) []string {
	t.Helper()

	var out []string

	for _, id := range docker.Listing(t, rules.LabelCheck+"="+checkID).Containers {
		labels := labelsOf(t, docker, id)
		if labels[rules.LabelKind] == string(kind) && (service == "" || labels[rules.LabelService] == service) {
			out = append(out, id)
		}
	}

	return out
}

// planted narrows a toy run to the planted consumer.
func planted() []string {
	return []string{consumerFlag, plantedConsumer}
}

func TestTheLineCounterIsRestoredEveryStart(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	docker := dockertest.Require(t).Docker(t)

	var (
		mu     sync.Mutex
		counts []int
	)

	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions, Args: project.Args("check", nil, planted()...),
		BeforeStart: func(id string) {
			labels := labelsOf(t, docker, id)
			if labels[rules.LabelKind] != string(rules.KindTarget) {
				return
			}

			for _, restore := range containersOf(t, docker, labels[rules.LabelCheck], rules.KindRestore, lineService) {
				value, err := line.Get(t.Context(), docker.Port(t, restore, linePort).String())
				if err != nil {
					continue
				}

				mu.Lock()

				counts = append(counts, value)

				mu.Unlock()
			}
		},
	})

	t.Logf("target starts inspected=%d counters=%v", len(counts), counts)

	if len(counts) < 3 {
		t.Fatalf("read the line counter before %d target starts, want at least 3", len(counts))
	}

	for index, value := range counts {
		if value != 41 {
			t.Errorf("start %d: the line counter reads %d before the target starts, want the seeded 41", index, value)
		}
	}

	if r.ExitCode != report.ExitFail {
		t.Errorf("exit %d, want 1", r.ExitCode)
	}
}

func TestAPostgresKeepingDataInItsVolumeIsRefused(t *testing.T) {
	t.Parallel()

	runCases(t, []Case{pgVolumeCase()})
}

// pgVolumeCase is the case TestAPostgresKeepingDataInItsVolumeIsRefused runs.
func pgVolumeCase() Case {
	return Case{Name: "pg-volume", Rows: []string{"E9"}, Run: func(t *testing.T) {
		t.Helper()

		// The entrypoint puts the cluster in the image's own VOLUME, whatever PGDATA Stutter sets.
		project, path := overlay(t, "pg-volume", "services:\n  db:\n    entrypoint: [\"sh\", \"-c\", "+
			"\"PGDATA=/var/lib/postgresql/data exec docker-entrypoint.sh postgres\"]\n")
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions,
			Args: project.Args("check", []string{path}, planted()...),
		})
		exitNaming(t, r, report.ExitSetupError, "db", "PG_VERSION")

		if id, err := identity.Parse(r.Stdout); err == nil && len(id.Findings) != 0 {
			t.Errorf("a refused datastore still produced %d findings", len(id.Findings))
		}
	}}
}

func TestOnlyACompletedJobSeedsThroughTheBinary(t *testing.T) {
	t.Parallel()

	project, started := overlay(t, "migrate-started",
		"services:\n  app:\n    depends_on:\n      migrate:\n        condition: service_started\n")
	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Args: project.Args("check", []string{started}, planted()...),
	})

	jobs := 0

	for _, in := range r.Recorder.InspectsOf(string(rules.KindJob), dockertest.PhaseCreate) {
		if in.Kind == string(rules.KindJob) && strings.Contains(string(in.Raw), `"migrate"`) {
			jobs++
		}
	}

	t.Logf("migrate job containers=%d", jobs)

	if jobs != 0 {
		t.Errorf("migrate ran as a job %d times, though nothing waits for it to complete", jobs)
	}

	if strings.Contains(r.Stdout, "migrate (job)") {
		t.Error("migrate is classified a job though no service waits for it to complete")
	}
}

func TestSiblingsAndUnusedServicesAreNeverStarted(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Args: project.Args("check", []string{project.Overlay("roles")}, consumerFlag, "httpguard"),
	})

	for _, in := range r.Recorder.InspectsOf("", dockertest.PhaseCreate) {
		for _, service := range []string{"notifier", "spare", "reporting"} {
			if strings.Contains(in.Name, service) {
				t.Errorf("a container was created for %s, which is never started: %s", service, in.Name)
			}
		}
	}

	attached, path := overlay(t, "attached", "services:\n  sidecar:\n    image: postgres:18-alpine\n"+
		"    network_mode: service:app\n")
	refusedWith(t, attached, []string{path}, []string{"sidecar"})
}

func TestAKilledDependencyStopsTheRun(t *testing.T) {
	t.Parallel()

	runCases(t, []Case{killedDependencyCase()})
}

// killedDependencyCase is the case TestAKilledDependencyStopsTheRun runs.
func killedDependencyCase() Case {
	return Case{Name: "killed-dependency", Rows: []string{"E24"}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		docker := dockertest.Require(t).Docker(t)

		var targets atomic.Int32

		// The line server restored for the second run dies just before that run's target starts, so
		// the run meets a dependency that is gone rather than one the next restore replaces.
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions, Args: project.Args("check", nil, planted()...),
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
		exitNaming(t, r, report.ExitSetupError, lineService)

		if id, err := identity.Parse(r.Stdout); err == nil && len(id.Findings) != 0 {
			t.Errorf("a run whose dependency died still produced %d findings", len(id.Findings))
		}
	}}
}

func TestTwoDatastoresAreSeededAndRestoredIndependently(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Args: project.Args("check", []string{project.Overlay("two-postgres")}, planted()...),
	})
	id := read(t, r)

	seeds := map[string]int{}
	for _, in := range r.Recorder.InspectsOf(string(rules.KindSeed), dockertest.PhaseCreate) {
		seeds[serviceOf(in)]++
	}

	restores := map[string]int{}
	for _, in := range r.Recorder.InspectsOf(string(rules.KindRestore), dockertest.PhaseCreate) {
		restores[serviceOf(in)]++
	}

	starts := len(r.Recorder.InspectsOf(string(rules.KindTarget), dockertest.PhaseCreate))
	t.Logf("seeds=%v restores=%v target starts=%d", seeds, restores, starts)

	for _, db := range []string{"db", "db2"} {
		if seeds[db] != 1 || restores[db] < starts {
			t.Errorf("%s: %d seeds and %d restores for %d starts, want one seed and a restore per start", db,
				seeds[db], restores[db], starts)
		}
	}

	for key, held := range id.Gates {
		if !held {
			t.Errorf("gate %s violated", key)
		}
	}
}

// serviceOf reads a read-back's Stutter service label.
func serviceOf(in dockertest.Inspect) string {
	var c labelled
	if json.Unmarshal(in.Raw, &c) != nil {
		return ""
	}

	return c.Config.Labels[rules.LabelService]
}

func TestALateListeningDependencyIsAwaited(t *testing.T) {
	t.Parallel()

	// Longer than the steps between a dependency's restore and the target's start take, and within the
	// dependency readiness bound.
	const listenDelay = 3 * time.Second

	project := audit.Fixture(t)
	docker := dockertest.Require(t).Docker(t)
	knobs := project.Knobs(t, appService, map[string]string{"TOY_DIAL_LINE_AT_START": "1"})
	late := project.Knobs(t, lineService, map[string]string{"LINE_LISTEN_DELAY": listenDelay.String()})

	var (
		mu        sync.Mutex
		lineStart time.Time
		gaps      []time.Duration
	)

	// A target may start only once the line server restored for it listens: never sooner after that
	// server's own start than its listen delay.
	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Args: project.Args("check", []string{knobs, late}, planted()...),
		BeforeStart: func(id string) {
			labels := labelsOf(t, docker, id)

			mu.Lock()
			defer mu.Unlock()

			switch {
			case labels[rules.LabelKind] == string(rules.KindRestore) && labels[rules.LabelService] == lineService:
				lineStart = time.Now()
			case labels[rules.LabelKind] == string(rules.KindTarget) && !lineStart.IsZero():
				gaps = append(gaps, time.Since(lineStart))
			default:
			}
		},
	})
	id := read(t, r)

	t.Logf("line restore start to target start: %v", gaps)

	if len(gaps) == 0 {
		t.Error("no target start followed a line restore")
	}

	for _, gap := range gaps {
		if gap < listenDelay {
			t.Errorf("a target started %v after its line server, before that server listened (%v)", gap, listenDelay)
		}
	}

	if r.ExitCode != report.ExitFail {
		t.Errorf("exit %d, want 1: the planted consumer still fails behind a dependency that listens late\n%s",
			r.ExitCode, r.Stdout)
	}

	for key, held := range id.Gates {
		if !held {
			t.Errorf("gate %s violated", key)
		}
	}
}

func TestTheKitchenSinkTargetIsAudited(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	config := filepath.Join(t.TempDir(), "docker-config")

	if err := os.MkdirAll(config, 0o700); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(filepath.Join(config, "config.json"), []byte(
		`{"proxies":{"default":{"httpProxy":"http://proxy.example.test:3128"}}}`), 0o600); err != nil {
		t.Fatal(err)
	}

	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions, Env: map[string]string{"DOCKER_CONFIG": config},
		Args: project.Args("check", []string{project.Overlay("kitchen-sink")}, planted()...),
	})

	targets := 0

	for _, in := range r.Recorder.InspectsOf(string(rules.KindTarget), dockertest.PhaseCreate) {
		targets++

		raw := string(in.Raw)
		for _, want := range []string{`"PASS=pa$word"`, `"SSL_CERT_FILE=/etc/stutter/ca.pem"`} {
			if !strings.Contains(raw, want) {
				t.Errorf("target %s does not carry %s", in.Name, want)
			}
		}

		for _, unwanted := range []string{"proxy.example.test", "legacy.example.test", "192.0.2.53"} {
			if strings.Contains(raw, unwanted) {
				t.Errorf("target %s still carries %s", in.Name, unwanted)
			}
		}

		var spec kitchenInspect
		if err := json.Unmarshal(in.Raw, &spec); err != nil {
			t.Fatalf("decode target %s: %v", in.Name, err)
		}

		if restart := spec.HostConfig.RestartPolicy.Name; restart != "" && restart != "no" ||
			len(spec.HostConfig.PortBindings) != 0 || spec.Config.Healthcheck == nil ||
			strings.Join(spec.Config.Healthcheck.Test, " ") != "NONE" {
			t.Errorf("target %s: restart %q, ports %v, healthcheck %+v; want no restart, no ports, NONE", in.Name,
				spec.HostConfig.RestartPolicy.Name, spec.HostConfig.PortBindings, spec.Config.Healthcheck)
		}

		for _, m := range in.Mounts {
			if m.Type == "bind" && m.RW {
				t.Errorf("target %s binds %s writable", in.Name, m.Source)
			}
		}
	}

	t.Logf("targets inspected=%d", targets)

	if targets == 0 {
		t.Error("targets inspected=0")
	}

	if spec := strings.Join(rowWith(read(t, r), "HTTPS_PROXY"), "\n"); !strings.Contains(spec, "HTTPS_PROXY") {
		t.Errorf("the spec changes do not name the removed proxy variable:\n%s", r.Stdout)
	}
}

// The parts of a target's inspect the kitchen sink judges, under the engine's own field names.
type (
	restartPolicy struct {
		Name string `json:"Name"` //nolint:tagliatelle // the engine's own field name.
	}
	kitchenHost struct {
		PortBindings  map[string]any `json:"PortBindings"`  //nolint:tagliatelle // the engine's own field name.
		RestartPolicy restartPolicy  `json:"RestartPolicy"` //nolint:tagliatelle // the engine's own field name.
	}
	healthcheck struct {
		Test []string `json:"Test"` //nolint:tagliatelle // the engine's own field name.
	}
	kitchenConfig struct {
		Healthcheck *healthcheck `json:"Healthcheck"` //nolint:tagliatelle // the engine's own field name.
	}
	kitchenInspect struct {
		Config     kitchenConfig `json:"Config"`     //nolint:tagliatelle // the engine's own field name.
		HostConfig kitchenHost   `json:"HostConfig"` //nolint:tagliatelle // the engine's own field name.
	}
)

// rowWith is the header row whose lines mention text.
func rowWith(id identity.Identity, text string) []string {
	for _, lines := range id.Rows {
		if strings.Contains(strings.Join(lines, "\n"), text) {
			return lines
		}
	}

	return nil
}

func TestTheBuildRouteMovesNoTag(t *testing.T) {
	t.Parallel()

	project, path := overlay(t, "tags", "services:\n  app:\n    image: toy.invalid/user-app:mine\n"+
		"    build:\n      context: .\n      dockerfile: service.Dockerfile\n"+
		"      tags: [\"toy.invalid/user-app:extra\"]\n"+
		"      cache_to: [\"type=inline\"]\n")
	project.Write(t, ".env", "COMPOSE_PROJECT_NAME=userproject\n")

	r := audit.Run(t, audit.Invocation{
		Project: &project, Dir: project.Dir, Expect: audit.Provisions,
		Env:  map[string]string{"COMPOSE_PROJECT_NAME": "shellproject"},
		Args: project.Args("check", []string{path}, planted()...),
	})

	for _, c := range r.Recorder.Calls() {
		for _, target := range c.Targets {
			if strings.Contains(target, "toy.invalid/user-app") {
				t.Errorf("call %s %s names the user's own tag", c.Method, c.Path)
			}
		}
	}

	for ref := range r.Docker.ImageTags(t) {
		if strings.HasPrefix(ref, "toy.invalid/user-app") {
			t.Errorf("the check left the user's tag %s", ref)
		}
	}
}

// nameKinds are the six ways a service can address the line dependency, each an overlay.
func nameKinds() map[string]string {
	return map[string]string{
		"container-name": "services:\n  line:\n    container_name: toy-line-by-name\n" +
			"  app:\n    environment:\n      LINE_ADDR: toy-line-by-name:7000\n",
		"hostname": "services:\n  line:\n    hostname: toyline\n" +
			"  app:\n    environment:\n      LINE_ADDR: toyline:7000\n",
		"alias": "services:\n  line:\n    networks:\n      default:\n        aliases: [counter]\n" +
			"  app:\n    environment:\n      LINE_ADDR: counter:7000\n",
		"link": "services:\n  app:\n    links: [\"line:tally\"]\n    environment:\n      LINE_ADDR: tally:7000\n",
	}
}

func TestEveryNameKindReachesTheDependency(t *testing.T) {
	t.Parallel()

	for name, body := range nameKinds() {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			project, path := overlay(t, name, body)
			r := audit.Run(t, audit.Invocation{
				Project: &project, Expect: audit.Provisions,
				Args: project.Args("check", []string{path}, planted()...),
			})

			if r.ExitCode != report.ExitFail {
				t.Errorf("exit %d, want the planted consumer's FAIL through the renamed dependency", r.ExitCode)
			}
		})
	}

	t.Run("double-claim", func(t *testing.T) {
		t.Parallel()

		project, path := overlay(t, "double-claim",
			"services:\n  spare:\n    image: postgres:18-alpine\n    hostname: db\n")
		refusedWith(t, project, []string{path}, []string{"db", "spare"})
	})
}

func TestALineageDatastoreBehindAMountedDSNIsObserved(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	project.Write(t, "secrets/dsn", "postgres://toy:toy@db:5432/toy?sslmode=disable\n")
	path := project.Write(t, "variants/dsn-file.yaml", "services:\n  app:\n    environment:\n"+
		"      DATABASE_URL: \"\"\n      DATABASE_URL_FILE: /run/dsn/dsn\n    volumes:\n      - ./secrets:/run/dsn\n")

	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Env:  map[string]string{"TOY_DB_PASSWORD": "toy"},
		Args: project.Args("check", []string{path}, consumerFlag, idempotentConsumer),
	})

	if r.ExitCode != report.ExitPass {
		t.Errorf("exit %d, want the idempotent control's PASS through a DSN only a mounted file holds", r.ExitCode)
	}
}

func TestSharedMountsRenderInTheHeader(t *testing.T) {
	t.Parallel()

	project, path := overlay(t, "shared-mounts", "services:\n  line:\n    volumes:\n      - ./shared:/shared-line:ro\n"+
		"  app:\n    volumes:\n      - common:/common\n  migrate:\n    volumes:\n      - common:/common\n"+
		"volumes:\n  common: {}\n")
	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Args: project.Args("check", []string{path}, consumerFlag, "nosuch"),
	})
	spec := strings.Join(rowWith(read(t, r), "shared with"), "\n")

	for _, want := range []string{lineService, "migrate"} {
		if !strings.Contains(spec, "shared with "+want) {
			t.Errorf("the spec changes do not name the mount shared with %s:\n%s", want, spec)
		}
	}
}

func TestTheOrdersHoldOnTheProductionPath(t *testing.T) {
	t.Parallel()

	project, path := overlay(
		t,
		"two-levels",
		"services:\n  line:\n    depends_on:\n      db:\n        condition: service_healthy\n",
	)

	var (
		mu    sync.Mutex
		order []string
	)

	docker := dockertest.Require(t).Docker(t)

	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions, Args: project.Args("check", []string{path}, planted()...),
		BeforeStart: func(id string) {
			labels := labelsOf(t, docker, id)
			if labels[rules.LabelKind] == string(rules.KindRestore) {
				mu.Lock()

				order = append(order, labels[rules.LabelService])

				mu.Unlock()
			}
		},
	})

	t.Logf("restore starts in order=%v", order)

	for index := 0; index+1 < len(order); index += 2 {
		if order[index] != "db" || order[index+1] != lineService {
			t.Errorf("restore starts %v: a dependency's fresh container must start before its dependent's", order)

			break
		}
	}

	if r.ExitCode != report.ExitFail || len(order) < 2 {
		t.Errorf("exit %d over %d restores\nstdout:\n%s\nstderr:\n%s", r.ExitCode, len(order), r.Stdout, r.Stderr)
	}
}

func TestAJobCreatesTheStreamOverTheSeedBus(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Args: project.Args("check", []string{project.Overlay("job-creates-stream")}, planted()...),
	})

	if probes := len(r.Recorder.InspectsOf(string(rules.KindProbe), dockertest.PhaseCreate)); probes != 0 {
		t.Errorf("a stream a job created still took %d probe starts", probes)
	}

	if r.ExitCode != report.ExitFail {
		t.Errorf("exit %d, want the planted consumer's FAIL", r.ExitCode)
	}
}

func TestAJobWritesThroughABusNameWithoutEffects(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	key := project.Knobs(t, "stream-setup", map[string]string{"STREAM_JOB_KV_KEY": "seeded"})
	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Args: project.Args("check", []string{project.Overlay("job-creates-stream"), key}, planted()...),
	})
	id := read(t, r)

	if r.ExitCode != report.ExitFail || len(id.Findings) != 2 {
		t.Errorf("exit %d with %d findings, want the planted consumer's two: the job's write adds nothing",
			r.ExitCode, len(id.Findings))
	}
}

func TestAFailingJobLeavesItsLogPath(t *testing.T) {
	t.Parallel()

	runCases(t, []Case{failingJobCase()})
}

// failingJobCase is the case TestAFailingJobLeavesItsLogPath runs.
func failingJobCase() Case {
	return Case{Name: "failing-job", Rows: []string{"E7"}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		sentinel := "sentinelmigrate" + strings.ToLower(filepath.Base(project.Dir))
		failing := project.Knobs(t, "migrate", map[string]string{"MIGRATE_FAIL": "1", "MIGRATE_SENTINEL": sentinel})

		// The job's own log holds the sentinel, as a job's log may; Stutter keeps it and never prints it.
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions, Args: project.Args("check", []string{failing}, planted()...),
		})
		exitNaming(t, r, report.ExitSetupError, "migrate")

		if n := strings.Count(r.Stdout+r.Stderr, sentinel); n != 0 {
			t.Errorf("the job's logged value reached the output %d times", n)
		}

		var logs []string

		for l := range strings.SplitSeq(r.Stderr, "\n") {
			if path, ok := strings.CutPrefix(l, "stutter: log "); ok {
				logs = append(logs, path)
			}
		}

		t.Logf("log paths=%v", logs)

		if len(logs) == 0 {
			t.Fatal("stderr names no log path")
		}

		for _, path := range logs {
			if _, err := os.Stat(path); err != nil {
				t.Errorf("the log path %s does not exist after the check: %v", path, err)
			}
		}
	}}
}

// provisioningCases are provisioning failures, each exiting 3 with its cause named.
func provisioningCases() []Case {
	failures := []struct {
		name, row, overlay string
		names              []string
		// fails before any create: a build that fails leaves nothing behind.
		createsNothing bool
	}{
		{
			name: "missing-dockerfile", row: "E4", names: []string{appService}, createsNothing: true,
			overlay: "services:\n  app:\n    build:\n      context: .\n      dockerfile: missing.Dockerfile\n",
		},
		{
			name: "dependency-entrypoint", row: "E6", names: []string{lineService},
			overlay: "services:\n  line:\n    entrypoint: [\"/nonexistent\"]\n",
		},
		{
			name: "target-entrypoint", row: "E10", names: []string{appService},
			overlay: "services:\n  app:\n    entrypoint: [\"/nonexistent\"]\n",
		},
		{
			name: "restore-exits", row: "E17", names: []string{lineService},
			overlay: "services:\n  line:\n    environment:\n      LINE_EXIT_IF_SEEDED: \"1\"\n",
		},
	}

	cases := make([]Case, 0, len(failures)+1)

	for _, f := range failures {
		cases = append(cases, Case{Name: f.name, Rows: []string{f.row}, Run: func(t *testing.T) {
			t.Helper()

			expect := audit.Provisions
			if f.createsNothing {
				expect = audit.NoMutation
			}

			project, path := overlay(t, f.name, f.overlay)
			r := audit.Run(t, audit.Invocation{
				Project: &project, Expect: expect, Args: project.Args("check", []string{path}, planted()...),
			})
			exitNaming(t, r, report.ExitSetupError, f.names...)
		}})
	}

	cases = append(cases, Case{Name: "memory-bucket", Rows: []string{"E41"}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		memory := project.Knobs(t, "stream-setup", map[string]string{"STREAM_JOB_MEMORY_KV": "1"})
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions,
			Args: project.Args("check", []string{project.Overlay("job-creates-stream"), memory}, planted()...),
		})
		exitNaming(t, r, report.ExitSetupError, "toy-job")
	}})

	return cases
}

func TestProvisioningFailuresExitThree(t *testing.T) {
	t.Parallel()

	runCases(t, provisioningCases())
}

// TestAHalfClosedRequestGetsItsReplyThroughTheRelay: the planted consumer's line client sends its request
// and half-closes before the reply. Where the engine reaches the host by its alias, the report
// discloses that such a reply is lost; elsewhere the reply arrives and the planted consumer is judged
// as the toy always judges it.
func TestAHalfClosedRequestGetsItsReplyThroughTheRelay(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	knobs := project.Knobs(t, appService, map[string]string{"TOY_LINE_HALF_CLOSE": "1"})
	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Args: project.Args("check", []string{knobs}, consumerFlag, plantedConsumer),
	})
	id := read(t, r)

	t.Logf("host mode %q", id.Mode)

	switch id.Mode {
	case harness.ModeHostAlias.String():
		for _, lines := range id.Rows {
			if strings.Contains(lines[0], id.Mode) && strings.Contains(strings.Join(lines, "\n"), "half-close") {
				return
			}
		}

		t.Errorf("host-alias mode without the half-close disclosure:\n%s", r.Stdout)
	case harness.ModeGateway.String():
		planted := slices.IndexFunc(id.Consumers, func(c identity.Consumer) bool { return c.Name == plantedConsumer })
		if r.ExitCode != report.ExitFail || planted < 0 || id.Consumers[planted].Bucket != report.BucketFail {
			t.Errorf("exit %d: want the planted consumer's FAIL, its line reply arriving after the half-close\n%s",
				r.ExitCode, r.Stdout)
		}
	default:
		t.Errorf("exit %d with no host mode rendered: the check never reached its topology\n%s", r.ExitCode, r.Stdout)
	}
}

// Postgres's own values these tests use: its image, its port, the SSLRequest code, and the answer of a
// server that accepts encryption.
const (
	postgresImage   = "postgres:18-alpine"
	postgresPort    = 5432
	sslRequestCode  = 80877103
	sslRequestBytes = 8
	acceptsTLS      = 'S'
	dialLimit       = 5 * time.Second
)

// tlsEntrypoint gives the server the certificate the test wrote, owned as Postgres demands of a key,
// and starts it with TLS on.
const tlsEntrypoint = "install -o postgres -g postgres -m 0600 /tls/server.key /tmp/server.key && " +
	"install -o postgres -g postgres -m 0644 /tls/server.crt /tmp/server.crt && " +
	"exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tmp/server.crt -c ssl_key_file=/tmp/server.key"

// tlsVariant is a toy copy whose database serves TLS, with a self-signed certificate, and whose target
// connects with sslmode — the client's default when empty.
func tlsVariant(t *testing.T, sslmode string) (audit.Project, string) {
	t.Helper()

	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}

	template := x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "db"}, DNSNames: []string{"db"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}

	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}

	private, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}

	dsn := "postgres://toy:${TOY_DB_PASSWORD:-toy}@db:5432/toy"
	if sslmode != "" {
		dsn += "?sslmode=" + sslmode
	}

	project, path := overlay(t, "tls-"+cmp.Or(sslmode, "default"), "services:\n  db:\n"+
		"    entrypoint: [\"sh\", \"-c\", \""+tlsEntrypoint+"\"]\n    volumes:\n      - ./tls:/tls:ro\n"+
		"  app:\n    environment:\n      DATABASE_URL: "+dsn+"\n")
	project.Write(t, "tls/server.crt", string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})))
	project.Write(t, "tls/server.key", string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private})))

	return project, path
}

// sslAnswer sends addr Postgres's SSLRequest directly and returns the one byte it answers.
func sslAnswer(t *testing.T, addr string) (byte, error) {
	t.Helper()

	conn, err := (&net.Dialer{Timeout: dialLimit}).DialContext(t.Context(), "tcp", addr)
	if err != nil {
		return 0, fmt.Errorf("dial %s: %w", addr, err)
	}

	defer func() { _ = conn.Close() }()

	if err = conn.SetDeadline(time.Now().Add(dialLimit)); err != nil {
		return 0, fmt.Errorf("deadline: %w", err)
	}

	request := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, sslRequestBytes), sslRequestCode)
	if _, err = conn.Write(request); err != nil {
		return 0, fmt.Errorf("send the SSLRequest: %w", err)
	}

	answer := make([]byte, 1)
	if _, err = io.ReadFull(conn, answer); err != nil {
		return 0, fmt.Errorf("read the answer: %w", err)
	}

	return answer[0], nil
}

func TestPostgresTLSThroughTheBinary(t *testing.T) {
	t.Parallel()

	t.Run("default-client", func(t *testing.T) {
		t.Parallel()

		project, path := tlsVariant(t, "")
		docker := dockertest.Require(t).Docker(t)

		var (
			mu      sync.Mutex
			answers []byte
		)

		// Before every start the restored database is asked directly: it must offer TLS, or the variant
		// proves nothing about a proxy that never lets the request through.
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions, Args: project.Args("check", []string{path}, planted()...),
			BeforeStart: func(id string) {
				labels := labelsOf(t, docker, id)
				if labels[rules.LabelKind] != string(rules.KindTarget) {
					return
				}

				for _, restore := range containersOf(t, docker, labels[rules.LabelCheck], rules.KindRestore, "db") {
					answer, err := sslAnswer(t, docker.Port(t, restore, postgresPort).String())
					if err != nil {
						t.Errorf("ask the restored database: %v", err)

						continue
					}

					mu.Lock()

					answers = append(answers, answer)

					mu.Unlock()
				}
			},
		})

		t.Logf("SSLRequest answers of the restored database before each start=%q", answers)

		if len(answers) == 0 || bytes.Count(answers, []byte{acceptsTLS}) != len(answers) {
			t.Errorf("the restored database answered %q, want %q before every start", answers, acceptsTLS)
		}

		if r.ExitCode != report.ExitFail || !strings.Contains(r.Stdout, string(effect.KindPostgres)) {
			t.Errorf("exit %d, want the planted consumer's FAIL reporting %s effects\nstdout:\n%s\nstderr:\n%s",
				r.ExitCode, effect.KindPostgres, r.Stdout, r.Stderr)
		}
	})

	t.Run("require-client", func(t *testing.T) {
		t.Parallel()

		project, path := tlsVariant(t, "require")
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions, Args: project.Args("check", []string{path}, planted()...),
		})
		exitNaming(t, r, report.ExitSetupError, "db", "sslmode")
	})
}

// lineagelessPostgres imports the Postgres image's filesystem as an image keeping none of its
// configuration — no PG_MAJOR or PG_VERSION, an entrypoint whose first word is not postgres — so only
// the handshake can tell that it serves Postgres. It returns the image's reference.
func lineagelessPostgres(t *testing.T, docker *dockertest.Docker) string {
	t.Helper()

	archive, err := os.CreateTemp(t.TempDir(), "postgres-*.tar")
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = archive.Close() }()

	docker.Export(t, docker.Create(t, dockertest.CreateSpec{Image: postgresImage}), archive)

	if _, err = archive.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}

	ref := "toy.invalid/datastore:" + strings.ToLower(rand.Text())
	docker.Import(t, archive, ref, []string{
		"ENV PGDATA=/var/lib/postgresql/data", `ENTRYPOINT ["docker-entrypoint.sh", "postgres"]`, "EXPOSE 5432",
	})

	return ref
}

// classified is a verifier's life as the recorder saw it: its create and its removal.
type classified struct {
	create, remove dockertest.Call
}

// verifierOf finds service's verifier among the recorded calls; ok is false when there was none, or it
// was never removed.
func verifierOf(r audit.Result, service string) (classified, bool) {
	var found classified

	ins := r.Recorder.InspectsOf(string(rules.KindVerifier), dockertest.PhaseCreate)
	at := slices.IndexFunc(ins, func(in dockertest.Inspect) bool { return serviceOf(in) == service })

	if at < 0 {
		return found, false
	}

	for _, c := range r.Recorder.Calls() {
		switch {
		case c.Seq == ins[at].Seq:
			found.create = c
		case c.Method == http.MethodDelete && strings.Contains(c.Path, ins[at].ID):
			found.remove = c
		default:
		}
	}

	return found, found.create.Seq != 0 && found.remove.Seq != 0
}

func TestAPromotedEndpointIsObservedAsPostgres(t *testing.T) {
	t.Parallel()

	// The startup limit bounds the handshake; an unserved port spends all of it.
	const (
		startup = 20 * time.Second
		unused  = "7001"
	)

	project := audit.Fixture(t)
	image := lineagelessPostgres(t, dockertest.Require(t).Docker(t))
	project.Write(t, "secrets/dsn", "postgres://toy:toy@db:5432/toy?sslmode=disable\n")
	path := project.Write(t, "variants/promoted.yaml", "services:\n  db:\n    image: "+image+"\n"+
		"    expose: [\""+unused+"\"]\n  app:\n    environment:\n"+
		"      DATABASE_URL: \"\"\n      DATABASE_URL_FILE: /run/dsn/dsn\n    volumes:\n      - ./secrets:/run/dsn\n")

	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions, Env: map[string]string{"TOY_DB_PASSWORD": "toy"},
		Args: project.Args("check", []string{path}, append(planted(), "--startup", startup.String())...),
	})

	verifier, ok := verifierOf(r, "db")
	if !ok {
		t.Fatalf("no verifier of db was created and removed\nstdout:\n%s\nstderr:\n%s", r.Stdout, r.Stderr)
	}

	took := verifier.remove.At.Sub(verifier.create.At)
	calls := r.Recorder.Calls()
	seed := 0

	isSeed := func(c dockertest.Call) bool { return c.Kind == string(rules.KindSeed) }
	if at := slices.IndexFunc(calls, isSeed); at >= 0 {
		seed = calls[at].Seq
	}

	t.Logf("db verifier: created at call %d, removed at call %d after %v (startup limit %v); first seed create %d",
		verifier.create.Seq, verifier.remove.Seq, took, startup, seed)

	if seed == 0 || verifier.remove.Seq > seed {
		t.Errorf("the verifier was removed at call %d, the first seed created at call %d", verifier.remove.Seq, seed)
	}

	// An unserved port answers none only at the limit: an answer before two thirds of it is one the
	// handshake did not wait out, and one past it by more than a second is a limit not applied.
	if took < startup*2/3 || took > startup+time.Second {
		t.Errorf("the verifier lived %v, want the %v startup limit within a second", took, startup)
	}

	promotedRows(t, r, unused)
}

// promotedRows checks the report: the endpoint promoted, the unserved port reported, the effects SQL.
func promotedRows(t *testing.T, r audit.Result, unused string) {
	t.Helper()

	id := read(t, r)
	seeds := strings.Join(rowWith(id, "promoted to Postgres"), "\n")

	t.Logf("seed row:\n%s", seeds)

	for _, want := range []string{"promoted to Postgres 5432", "not listening " + unused} {
		if !strings.Contains(seeds, want) {
			t.Errorf("the seed row does not say %q:\n%s", want, r.Stdout)
		}
	}

	kinds := effectKinds(r.Stdout)
	if r.ExitCode != report.ExitFail || kinds[effect.KindPostgres] == 0 || kinds[effect.KindOpaque] > 0 {
		t.Errorf("exit %d, effect kinds %v: want the planted consumer's FAIL reported in %s effects, none %s"+
			"\nstdout:\n%s", r.ExitCode, kinds, effect.KindPostgres, effect.KindOpaque, r.Stdout)
	}
}

// effectKinds counts the kinds of the effects a report prints beneath its findings. Only an effect
// line is read: the report's other text may name a kind, as the host-alias disclosure names opaque.
func effectKinds(stdout string) map[effect.Kind]int {
	// The labels the report puts before an effect; the clean run's summary line reads "Clean run:".
	const clean, mutated = "clean", "mutated"

	kinds := map[effect.Kind]int{}

	for text := range strings.Lines(stdout) {
		label, rendered, ok := strings.Cut(text, " run: ")
		label = strings.TrimSpace(label)

		if fields := strings.Fields(rendered); ok && (label == clean || label == mutated) && len(fields) > 0 {
			kinds[effect.Kind(fields[0])]++
		}
	}

	return kinds
}

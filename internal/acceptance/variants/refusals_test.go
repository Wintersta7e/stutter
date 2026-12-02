package variants_test

import (
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
	"github.com/Wintersta7e/stutter/internal/report"
)

// refusal is one compose overlay a check refuses before it changes anything, and what the refusal must
// name.
type refusal struct {
	// prepare, when set, makes what the overlay names in the toy's copy.
	prepare func(t *testing.T, project audit.Project)
	name    string
	overlay string
	names   []string
	rows    []string
}

// asCases turns refusals into cases.
func asCases(refusals []refusal) []Case {
	cases := make([]Case, 0, len(refusals))

	for _, r := range refusals {
		cases = append(cases, Case{Name: r.name, Rows: r.rows, Run: func(t *testing.T) {
			t.Helper()

			project, path := overlay(t, r.name, r.overlay)
			if r.prepare != nil {
				r.prepare(t, project)
			}

			refusedWith(t, project, []string{path}, r.names)
		}})
	}

	return cases
}

// app is an overlay of the toy's service under test.
func app(body string) string {
	return "services:\n  app:\n" + body
}

// classCases are one overlay per refused-key class. K14 — a key compose accepts and the key table
// does not list — has no overlay: compose's own schema refuses every key the table leaves out.
func classCases() []Case {
	return asCases([]refusal{
		{
			name:    "K1-privileged",
			overlay: app("    privileged: true\n"),
			names:   []string{keyPrivileged},
			rows:    []string{"K1", "E3"},
		},
		{
			name:    "K2-cap-add",
			overlay: app("    cap_add: [SYS_ADMIN]\n"),
			names:   []string{"cap_add"},
			rows:    []string{"K2"},
		},
		{
			name:    "K3-network-mode",
			overlay: app("    network_mode: host\n"),
			names:   []string{"network_mode"},
			rows:    []string{"K3"},
		},
		{
			name:    "K3-network-mode-dependency",
			overlay: "services:\n  line:\n    network_mode: host\n",
			names:   []string{"network_mode"},
			rows:    []string{"K3"},
		},
		{name: "K4-pid", overlay: app("    pid: host\n"), names: []string{"pid"}, rows: []string{"K4"}},
		{
			name:    "K5-devices",
			overlay: app("    devices: [\"/dev/null:/dev/null\"]\n"),
			names:   []string{keyDevices},
			rows:    []string{"K5"},
		},
		{name: "K6-runtime", overlay: app("    runtime: runc\n"), names: []string{"runtime"}, rows: []string{"K6"}},
		{
			name:    "K7-volumes-from",
			overlay: app("    volumes_from: [db]\n"),
			names:   []string{"volumes_from"},
			rows:    []string{"K7"},
		},
		{
			name:    "K8-post-start",
			overlay: app("    post_start:\n      - command: [\"true\"]\n"),
			names:   []string{"post_start"},
			rows:    []string{"K8"},
		},
		{
			name: "K9-external-volume", rows: []string{"K9"}, names: []string{"external"},
			overlay: app("    volumes:\n      - outside:/outside\n") + "volumes:\n  outside:\n    external: true\n",
		},
		{
			name:    "K10-missing-bind",
			overlay: app("    volumes:\n      - ./nowhere:/nowhere\n"),
			names:   []string{"nowhere"},
			rows:    []string{"K10"},
		},
		{
			name:  "K11-read-only-config",
			rows:  []string{"K11"},
			names: []string{"configs"},
			overlay: app(
				"    read_only: true\n    configs:\n      - source: settings\n        target: /etc/settings\n",
			) +
				"configs:\n  settings:\n    content: x\n",
		},
		{
			name:    "K12-namespace-label",
			overlay: app("    labels:\n      " + rules.LabelCheck + ": x\n"),
			names:   []string{rules.LabelCheck},
			rows:    []string{"K12"},
		},
		{
			name:    "K13-ca-path",
			overlay: app("    tmpfs: [\"/etc\"]\n"),
			names:   []string{"tmpfs"},
			rows:    []string{classCAPath},
		},
	})
}

func TestEachRefusedClassExitsThree(t *testing.T) {
	t.Parallel()

	runCases(t, classCases())
}

// caPathCases reserve the CA's mount path and every parent, and nothing beside it.
func caPathCases() []Case {
	return asCases([]refusal{
		{
			name:    "bind-over-ca-dir",
			overlay: app("    volumes:\n      - ./shared:/etc/stutter\n"),
			names:   []string{"volumes[1].target", classCAPath},
			rows:    []string{classCAPath},
		},
		{
			name: "volume-over-etc", names: []string{"volumes[1].target", classCAPath}, rows: []string{classCAPath},
			overlay: app("    volumes:\n      - settings:/etc\n") + "volumes:\n  settings: {}\n",
		},
		{
			name:    "tmpfs-over-ca-dir",
			overlay: app("    tmpfs: [\"/etc/stutter\"]\n"),
			names:   []string{"tmpfs[0]", classCAPath},
			rows:    []string{classCAPath},
		},
		{
			name: "config-at-ca-path", names: []string{"configs.ca.target", classCAPath}, rows: []string{classCAPath},
			overlay: app("    configs:\n      - source: ca\n        target: /etc/stutter/ca.pem\n") +
				"configs:\n  ca:\n    content: x\n",
		},
	})
}

func TestTheCAPathIsReservedThroughTheBinary(t *testing.T) {
	t.Parallel()

	runCases(t, caPathCases())

	t.Run("sibling-path-accepted", func(t *testing.T) {
		t.Parallel()

		project, path := overlay(t, "beside-ca", app("    tmpfs: [\"/etc/stutter-other\"]\n"))
		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions,
			Args: project.Args("check", []string{path}, consumerFlag, "nosuch"),
		})

		if strings.Contains(r.Stdout+r.Stderr, "/etc/stutter-other") && r.ExitCode == 3 &&
			!strings.Contains(r.Stdout, "nosuch") {
			t.Errorf("a mount beside the CA path was refused:\n%s", r.Stdout)
		}
	})
}

func TestBindGuardsThroughTheBinary(t *testing.T) {
	t.Parallel()

	t.Run("missing-source", func(t *testing.T) {
		t.Parallel()

		project, path := overlay(t, "missing", app("    volumes:\n      - ./absent:/absent\n"))
		refusedWith(t, project, []string{path}, []string{"absent"})

		if _, err := os.Stat(filepath.Join(project.Dir, "absent")); err == nil {
			t.Error("the refused bind's source was created")
		}
	})

	t.Run("socket-source", func(t *testing.T) {
		t.Parallel()

		project, path := overlay(t, "socket", app("    volumes:\n      - /var/run/docker.sock:/var/run/docker.sock\n"))
		refusedWith(t, project, []string{path}, []string{"docker.sock"})
	})

	t.Run("rw-bind-unchanged", func(t *testing.T) {
		t.Parallel()

		project := audit.Fixture(t)
		sentinel := filepath.Join(project.Dir, "shared", "placeholder.txt")

		before, err := os.ReadFile(sentinel)
		if err != nil {
			t.Fatal(err)
		}

		audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions,
			Args: project.Args("check", nil, consumerFlag, plantedConsumer),
		})

		after, err := os.ReadFile(sentinel)
		if err != nil || string(after) != string(before) {
			t.Errorf("the rw bind's file changed during the check: %v", err)
		}
	})
}

// storageCases are the storage refusals: each exits 3 before anything is created.
func storageCases() []Case {
	return asCases([]refusal{
		{
			name: "external-volume", names: []string{"external"}, rows: []string{"E3"},
			overlay: app("    volumes:\n      - outside:/outside\n") + "volumes:\n  outside:\n    external: true\n",
		},
		{
			name:    "missing-bind",
			overlay: app("    volumes:\n      - ./gone:/gone\n"),
			names:   []string{"gone"},
			rows:    []string{"E3"},
		},
		{
			name:    "docker-sock",
			overlay: app("    volumes:\n      - /var/run/docker.sock:/sock\n"),
			names:   []string{"docker.sock"},
			rows:    []string{"E3"},
		},
		{
			name:    "pseudo-filesystem",
			overlay: app("    volumes:\n      - /var/run:/host-run\n"),
			names:   []string{"/var/run"},
			rows:    []string{"E3"},
		},
		{
			// A directory on an ordinary filesystem, refused only for the socket beneath it.
			name:    "socket-directory",
			overlay: app("    volumes:\n      - ./sockets:/sockets\n"),
			names:   []string{"sockets"},
			rows:    []string{"E3"},
			prepare: listenInSockets,
		},
		{
			name:    keyPrivileged,
			overlay: app("    privileged: true\n"),
			names:   []string{keyPrivileged},
			rows:    []string{"E3"},
		},
		{
			name:    keyDevices,
			overlay: app("    devices: [\"/dev/null:/dev/null\"]\n"),
			names:   []string{keyDevices},
			rows:    []string{"E3"},
		},
		{
			name:    "volumes-from",
			overlay: app("    volumes_from: [db]\n"),
			names:   []string{"volumes_from"},
			rows:    []string{"E3"},
		},
		{
			name:    "use-api-socket",
			overlay: app("    use_api_socket: true\n"),
			names:   []string{"use_api_socket"},
			rows:    []string{"E3"},
		},
		{
			name:    "check-label",
			overlay: app("    labels:\n      " + rules.LabelCheck + ": x\n"),
			names:   []string{rules.LabelCheck},
			rows:    []string{"E3"},
		},
	})
}

// listenInSockets holds a unix socket open in the copy's sockets directory for the test's life.
func listenInSockets(t *testing.T, project audit.Project) {
	t.Helper()

	dir := filepath.Join(project.Dir, "sockets")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "unix", filepath.Join(dir, "s.sock"))
	if err != nil {
		t.Fatalf("listen on a socket in the bind source: %v", err)
	}

	t.Cleanup(func() { _ = listener.Close() })
}

func TestStorageRefusalsMutateNothing(t *testing.T) {
	t.Parallel()

	runCases(t, storageCases())
}

// externalHostCases name a datastore host outside the model.
func externalHostCases() []Case {
	return asCases([]refusal{
		{
			name: "target-dsn", names: []string{appService, "db.example.test"}, rows: []string{"E2"},
			overlay: app("    environment:\n      DATABASE_URL: postgres://toy@db.example.test:5432/toy\n"),
		},
		{
			name:    "job-dsn-localhost",
			names:   []string{"migrate", "localhost"},
			rows:    []string{"E2"},
			overlay: "services:\n  migrate:\n    environment:\n      DATABASE_URL: postgres://toy@localhost:5432/toy\n",
		},
		{
			name: "dependency-ip-literal", names: []string{lineService, "192.0.2.7"}, rows: []string{"E2"},
			overlay: "services:\n  line:\n    environment:\n      DATABASE_URL: postgres://toy:x@192.0.2.7:5432/toy\n",
		},
	})
}

func TestAnExternalDatastoreHostRefusesTheCheck(t *testing.T) {
	t.Parallel()

	runCases(t, externalHostCases())
}

func TestASentinelInEveryInputNeverLeaks(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	sentinel := "sentinelinputs" + strings.ToLower(filepath.Base(project.Dir))

	project.Write(t, ".env", "TOY_INPUT_SECRET="+sentinel+"\n")
	path := project.Write(t, "variants/inputs.yaml", app("    environment:\n      TOY_EXTRA: "+sentinel+"\n"+
		"    build:\n      context: .\n      dockerfile: service.Dockerfile\n"+
		"      args:\n        TOY_ARG: "+sentinel+"\n"+
		"    configs:\n      - source: secretish\n        target: /etc/secretish\n")+
		"configs:\n  secretish:\n    content: "+sentinel+"\n")

	r := audit.Run(t, audit.Invocation{
		Project: &project, Dir: project.Dir, Sentinel: sentinel,
		Expect: audit.Provisions, Args: project.Args("check", []string{path}, consumerFlag, "nosuch"),
	})
	exitNaming(t, r, 3)

	broken, bad := overlay(t, "malformed", app("    mem_limit: "+sentinel+"\n"))
	echoed := audit.Run(t, audit.Invocation{
		Project: &broken, Sentinel: sentinel, Expect: audit.NoMutation,
		Args: broken.Args("check", []string{bad}),
	})
	exitNaming(t, echoed, 3)
}

func TestXStutterInTwoFilesIsRefusedOnTheFloorBinary(t *testing.T) {
	t.Parallel()

	for name, env := range map[string]map[string]string{
		"floor":   {"DOCKER_CONFIG": dockertest.Require(t).ComposeFloor(t)},
		"current": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			project := audit.Fixture(t)
			first := project.Write(t, "first.yaml", "x-stutter:\n  roles:\n    line: other\n")
			second := project.Write(t, "second.yaml", "x-stutter:\n  roles:\n    line: other\n")

			r := audit.Run(t, audit.Invocation{
				Project: &project, Env: env, Expect: audit.NoMutation,
				Args: project.Args("check", []string{first, second}),
			})
			exitNaming(t, r, 3, "first.yaml", "second.yaml")
		})
	}
}

// Canned engine answers, in the shape the product's precondition templates print.
const (
	cannedNoEngine = `{"cli_version":"29.6.2","server_version":"29.6.2","api_version":"1.55",` +
		`"platform":"Docker Engine - Community","os":"linux","arch":"amd64","components":["containerd"]}`
	cannedRootless = `{"id":"canned","security_options":["name=seccomp,profile=builtin","name=rootless"],` +
		`"default_runtime":"runc","plugins":[{"name":"compose","version":"5.3.1"}]}`
	cannedOldCompose = `{"id":"canned","security_options":["name=seccomp,profile=builtin"],` +
		`"default_runtime":"runc","plugins":[{"name":"compose","version":"2.20.0"}]}`
)

// precondition is one engine a check must refuse before it records anything.
type precondition struct {
	env    map[string]string
	canned map[string]string
	name   string
	names  []string
	expect audit.Expect
}

// preconditionCases are the engine preconditions, each refused with exit 3.
func preconditionCases() []Case {
	preconditions := []precondition{
		{
			name: "tcp-endpoint", env: map[string]string{dockerHost: "tcp://127.0.0.1:1"}, names: []string{"tcp://"},
			expect: audit.Unreachable,
		},
		{
			name:   "no-engine-component",
			canned: map[string]string{verbVersion: cannedNoEngine},
			names:  []string{"Engine"},
			expect: audit.Unreachable,
		},
		{
			name: "rootless", canned: map[string]string{"info": cannedRootless}, names: []string{"rootless"},
			expect: audit.NoMutation,
		},
		{
			name: "compose-below-floor", canned: map[string]string{"info": cannedOldCompose}, names: []string{"2.20.0"},
			expect: audit.NoMutation,
		},
		{
			name: "docker-off-path", env: map[string]string{"PATH": "/nonexistent"}, names: []string{"docker"},
			expect: audit.NoDocker,
		},
		{
			name: "dead-socket", env: map[string]string{dockerHost: "unix:///nonexistent.sock"},
			names: []string{"nonexistent.sock"}, expect: audit.Unreachable,
		},
	}

	cases := make([]Case, 0, len(preconditions))

	for _, p := range preconditions {
		cases = append(cases, Case{Name: p.name, Rows: []string{"E1"}, Run: func(t *testing.T) {
			t.Helper()

			project := audit.Fixture(t)
			shim := audit.ShimPassThrough

			if p.canned != nil {
				shim = audit.ShimCanned
			}

			r := audit.Run(t, audit.Invocation{
				Project: &project, Env: p.env, Canned: p.canned, Shim: shim,
				Expect: p.expect, Args: project.Args("check", nil),
			})
			exitNaming(t, r, 3, p.names...)

			if files := filesIn(t, r.StateDir); files != 0 {
				t.Errorf("a refused engine left %d files in the state directory", files)
			}
		}})
	}

	return cases
}

// filesIn counts the regular files under dir.
func filesIn(t *testing.T, dir string) int {
	t.Helper()

	n := 0

	err := filepath.WalkDir(dir, func(_ string, entry fs.DirEntry, err error) error {
		if err == nil && entry.Type().IsRegular() {
			n++
		}

		return err
	})
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("walk %s: %v", dir, err)
	}

	return n
}

func TestEnginePreconditionsRefuseThroughTheBinary(t *testing.T) {
	t.Parallel()

	runCases(t, preconditionCases())
}

// argumentCases are refusals of the command line: none reaches Docker.
func argumentCases() []Case {
	arguments := map[string]struct {
		args func(audit.Project) []string
		row  string
	}{
		"no-service": {row: "E53", args: func(p audit.Project) []string {
			return []string{"check", "--compose", p.Compose, "--stream", "ORDERS", "--corpus", p.Messages}
		}},
		"service-twice": {row: "E58", args: func(p audit.Project) []string {
			return p.Args("check", nil, "--service", appService)
		}},
		"positional": {row: "E59", args: func(p audit.Project) []string {
			return p.Args("check", nil, "stray")
		}},
		"invalid-routes": {row: "E60", args: func(p audit.Project) []string {
			return p.Args("check", nil, "--routes", filepath.Join(p.Dir, "compose.yaml"))
		}},
	}

	cases := make([]Case, 0, len(arguments))

	for name, a := range arguments {
		cases = append(cases, Case{Name: name, Rows: []string{a.row}, Run: func(t *testing.T) {
			t.Helper()

			project := audit.Fixture(t)
			r := audit.Run(t, audit.Invocation{Project: &project, Args: a.args(project), Expect: audit.NoDocker})
			exitNaming(t, r, 3)
		}})
	}

	return cases
}

func TestArgumentRefusalsNeverReachDocker(t *testing.T) {
	t.Parallel()

	runCases(t, argumentCases())
}

// stateCases are a state and a temp directory the check cannot use.
func stateCases() []Case {
	cases := make([]Case, 0, 2)

	for row, variable := range map[string]string{"E65": "XDG_STATE_HOME", "E66": "TMPDIR"} {
		cases = append(cases, Case{Name: variable, Rows: []string{row}, Run: func(t *testing.T) {
			t.Helper()

			project := audit.Fixture(t)
			locked := filepath.Join(t.TempDir(), "locked")

			if err := os.Mkdir(locked, 0o500); err != nil {
				t.Fatal(err)
			}

			t.Cleanup(func() {
				// A directory needs its search bit back before the test's temp directory can remove it.
				if err := os.Chmod(locked, 0o700); err != nil { //nolint:gosec // see above.
					t.Errorf("unlock %s: %v", locked, err)
				}
			})

			r := audit.Run(t, audit.Invocation{
				Project: &project, Env: map[string]string{variable: locked},
				Expect: audit.NoMutation, Args: project.Args("check", nil),
			})
			exitNaming(t, r, 3, locked)
		}})
	}

	return cases
}

func TestAnUnusableStateDirectoryRefusesTheCheck(t *testing.T) {
	t.Parallel()

	runCases(t, stateCases())
}

// tlsOpaqueCase is an encrypted endpoint on a dependency only bytes are observed of.
func tlsOpaqueCase() Case {
	return Case{Name: "tls-opaque", Rows: []string{"E69"}, Run: func(t *testing.T) {
		t.Helper()

		project, path := overlay(t, "tls-opaque", app("    environment:\n      CACHE_URL: rediss://line:7000\n"))
		refusedWith(t, project, []string{path}, []string{lineService, "7000", "rediss"})
	}}
}

func TestATLSFlaggedOpaqueEndpointIsRefused(t *testing.T) {
	t.Parallel()

	runCases(t, []Case{tlsOpaqueCase()})
}

// tlsBusCase is a bus the embedded server cannot stand in for.
func tlsBusCase() Case {
	return Case{Name: "tls-bus", Rows: []string{"E43"}, Run: func(t *testing.T) {
		t.Helper()

		project, path := overlay(t, "tls-bus", app("    environment:\n      NATS_URL: tls://bus:4222\n"))
		refusedWith(t, project, []string{path}, []string{"bus", "4222"})
	}}
}

func TestABusTheServerCannotStandInForIsRefused(t *testing.T) {
	t.Parallel()

	runCases(t, []Case{tlsBusCase()})
}

// commandCases are the commands that render no report.
func commandCases() []Case {
	commands := []struct {
		env    map[string]string
		name   string
		row    string
		args   []string
		code   int
		expect audit.Expect
	}{
		{name: "clean-dry-run", row: "E61", args: []string{"clean", "--dry-run"}, expect: audit.NoMutation},
		{
			name: "clean-dead-engine", row: "E62", args: []string{"clean"}, code: 3, expect: audit.Unreachable,
			env: map[string]string{dockerHost: "unix:///nonexistent.sock"},
		},
		{name: verbVersion, row: "E64", args: []string{verbVersion}, expect: audit.NoDocker},
		{name: "help", row: "E64", args: []string{"help"}, expect: audit.NoDocker},
	}

	cases := make([]Case, 0, len(commands))

	for _, c := range commands {
		cases = append(cases, Case{Name: c.name, Rows: []string{c.row}, Run: func(t *testing.T) {
			t.Helper()

			r := audit.Run(t, audit.Invocation{Args: c.args, Env: c.env, Expect: c.expect})
			exitNaming(t, r, c.code)
		}})
	}

	return cases
}

func TestCommandsWithoutAReportExitByTheirRow(t *testing.T) {
	t.Parallel()

	runCases(t, commandCases())
}

// cgoCase runs the toy with the build made with cgo on: the relay is this same binary inside a
// container holding nothing else, so a dynamically linked one is refused before anything is created.
func cgoCase() Case {
	return Case{Name: "cgo-build", Rows: []string{"E5"}, Run: func(t *testing.T) {
		t.Helper()

		project := audit.Fixture(t)
		r := audit.Run(t, audit.Invocation{
			Project: &project, Cgo: true, Expect: audit.NoMutation, Args: project.Args("check", nil, planted()...),
		})
		exitNaming(t, r, 3, "CGO_ENABLED=0")
	}}
}

func TestACgoBuildIsRefusedBeforeAnyResource(t *testing.T) {
	t.Parallel()

	runCases(t, []Case{cgoCase()})

	// The static build of the same tree runs the same check and creates its networks, read back from
	// the engine while its first container starts.
	t.Run("static-build", func(t *testing.T) {
		t.Parallel()

		project := audit.Fixture(t)
		docker := dockertest.Require(t).Docker(t)

		var networks atomic.Int64

		r := audit.Run(t, audit.Invocation{
			Project: &project, Expect: audit.Provisions, Args: project.Args("check", nil, planted()...),
			BeforeStart: func(id string) {
				if networks.Load() != 0 {
					return
				}

				if check := labelsOf(t, docker, id)[rules.LabelCheck]; check != "" {
					networks.CompareAndSwap(0, int64(len(docker.Listing(t, rules.LabelCheck+"="+check).Networks)))
				}
			},
		})

		t.Logf("static build: networks of the check at its first start=%d", networks.Load())

		if networks.Load() == 0 {
			t.Error("the static build's check created no network")
		}

		if r.ExitCode != report.ExitFail || strings.Contains(r.Stdout+r.Stderr, "CGO_ENABLED=0") {
			t.Errorf("exit %d, want the planted consumer's FAIL with no cgo refusal\nstdout:\n%s\nstderr:\n%s",
				r.ExitCode, r.Stdout, r.Stderr)
		}
	})
}

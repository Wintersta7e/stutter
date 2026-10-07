package toyflags_test

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/compose"
	"github.com/Wintersta7e/stutter/internal/report"
)

func TestConsumerFlagNarrowsTheToy(t *testing.T) {
	t.Parallel()

	narrowed := narrowedRun.Do(t, func(t *testing.T) audit.Result {
		t.Helper()

		return toyRun(t, "check", nil, "--consumer", idempotent)
	})

	if narrowed.ExitCode != report.ExitPass {
		t.Errorf("--consumer %s exits %d, want 0", idempotent, narrowed.ExitCode)
	}

	runs, err := identity.RunLines(narrowed.Stderr)
	if err != nil {
		t.Fatal(err)
	}

	for _, r := range runs {
		if r.Consumer != "" && r.Consumer != idempotent {
			t.Errorf("a run was made for %s, which --consumer left out", r.Consumer)
		}
	}

	id := read(t, narrowed)

	for _, name := range allConsumers() {
		want := report.BucketNotSelected

		// Left out comes first: a consumer --consumer leaves out is not-selected, whatever else it is.
		if name == idempotent {
			want = report.BucketPass
		}

		if got := bucketOf(id, name); got != want {
			t.Errorf("%s: bucket %q, want %q", name, got, want)
		}
	}

	refused := nosuch(t)
	if refused.ExitCode != report.ExitSetupError || !namesAll(refused.Stdout+refused.Stderr, allConsumers()) {
		t.Errorf("--consumer nosuch exits %d, want 3 naming all six consumers:\n%s", refused.ExitCode, refused.Stdout)
	}
}

func TestAServiceWithNoConsumerExitsTwo(t *testing.T) {
	t.Parallel()

	r := none(t)
	id := read(t, r)

	if r.ExitCode != report.ExitGateViolated || id.Discovered != 0 || id.Unnamed == "" {
		t.Errorf("exit %d discovered %d unnamed %q, want 2, 0 and the unnamed check", r.ExitCode, id.Discovered,
			id.Unnamed)
	}

	if held, named := firstGate(id, report.GateObservation); !named || held {
		t.Errorf("the observation gate: named=%t held=%t, want violated", named, held)
	}

	if id.Buckets[report.BucketPass] != 0 || strings.Contains(r.Stdout, "\nPASS ") {
		t.Error("a check of a service that consumes nothing passed something")
	}
}

// firstGate is the first gate of name the report names, and whether it held.
//
//nolint:nonamedreturns // two flags of one type: the names say which is which.
func firstGate(id identity.Identity, name report.Gate) (held, named bool) {
	for key, held := range id.Gates {
		if strings.HasSuffix(key, " "+string(name)) {
			return held, true
		}
	}

	return false, false
}

func TestAConsumerLicensingNoFaultIsHeld(t *testing.T) {
	t.Parallel()

	r := held(t)
	id := read(t, r)

	if r.ExitCode != report.ExitPass {
		t.Errorf("exit %d, want 0", r.ExitCode)
	}

	// MaxDeliver 1 refuses every redelivery fault; reorder stays legal at MaxAckPending 10, but the
	// wire cannot express it against a service that pulls for itself.
	for _, name := range checkedConsumers() {
		if got := bucketOf(id, name); got != report.BucketHeld {
			t.Errorf("%s: bucket %q, want held", name, got)
		}

		for _, c := range id.Coverage {
			if c.Consumer == name && (c.Attempted != 0 || c.Legal && c.Unexpressed == 0) {
				t.Errorf("%s: %s is legal and expressible with MaxDeliver 1: %+v", name, c.Fault, c)
			}
		}
	}

	// Each held consumer's coverage closes with why nothing was injected: its legal fault could not be
	// expressed on this path.
	if n := strings.Count(r.Stdout, "could not be expressed on this path"); n != len(checkedConsumers()) {
		t.Errorf("%d consumers close with the unexpressed line, want %d:\n%s", n, len(checkedConsumers()), r.Stdout)
	}

	if id.Buckets[report.BucketPass] != 0 {
		t.Errorf("%d consumers passed with no fault legal", id.Buckets[report.BucketPass])
	}
}

func TestMaxRunsIsPerConsumer(t *testing.T) {
	t.Parallel()

	r := toyRun(t, "check", nil, "--max-runs", "1")
	id := read(t, r)

	for _, name := range checkedConsumers() {
		attempted := 0

		for _, c := range id.Coverage {
			if c.Consumer == name {
				attempted += c.Attempted
			}
		}

		if attempted != 1 {
			t.Errorf("%s attempted %d faults under --max-runs 1, want exactly 1", name, attempted)
		}
	}
}

// routesFile writes a routes file answering the rates host with body, and returns its path.
func routesFile(t *testing.T, project audit.Project, body string) string {
	t.Helper()

	return project.Write(t, "routes.json", `{"routes": [{"host": "rates.example.test", "method": "GET", `+
		`"path": "/v1/seen/ord-quote-1", "status": 200, "text": "`+body+`"}]}`)
}

// routed is the toy's HTTP-guarded consumer with the rates host routed to a distinct reply.
func routed(t *testing.T) audit.Result {
	t.Helper()

	return routedRun.Do(t, func(t *testing.T) audit.Result {
		t.Helper()

		project := audit.Fixture(t)

		return audit.Run(t, audit.Invocation{Project: &project, Expect: audit.Provisions, Args: project.Args("check",
			nil, "--consumer", httpguard, "--routes", routesFile(t, project, "routed-reply-4f2a"))})
	})
}

// gateOne is gate mode on the HTTP-guarded consumer alone.
func gateOne(t *testing.T) audit.Result {
	t.Helper()

	return gateOneRun.Do(t, func(t *testing.T) audit.Result {
		t.Helper()

		return toyRun(t, "gate", nil, "--consumer", httpguard)
	})
}

// hostLine is the external host a report names, if any.
func hostLine(id identity.Identity, name string) (identity.Host, bool) {
	for _, h := range id.Hosts {
		if h.Name == name {
			return h, true
		}
	}

	return identity.Host{}, false
}

func TestARouteMakesItsHostRouted(t *testing.T) {
	t.Parallel()

	if h, ok := hostLine(read(t, routed(t)), "rates.example.test"); !ok || h.Routed == 0 {
		t.Errorf("with a route, rates.example.test = %+v (found %t), want routed:\n%s", h, ok, routed(t).Stdout)
	}

	if h, ok := hostLine(read(t, gateOne(t)), "rates.example.test"); !ok || h.Routed != 0 {
		t.Errorf("without a route, rates.example.test = %+v (found %t), want the default reply", h, ok)
	}

	project := audit.Fixture(t)
	bad := project.Write(t, "bad-routes.json", `{"routes": [{"path": "/x", "status": 99}]}`)

	r := audit.Run(t, audit.Invocation{
		Project: &project, Args: project.Args("check", nil, "--routes", bad),
		Expect: audit.NoDocker,
	})
	if r.ExitCode != report.ExitSetupError || !strings.Contains(r.Stderr+r.Stdout, filepath.Base(bad)) ||
		!strings.Contains(r.Stderr+r.Stdout, "routes[0].status") {
		t.Errorf("an invalid routes file exits %d, want 3 naming it and the JSON path:\n%s%s", r.ExitCode, r.Stdout,
			r.Stderr)
	}
}

func TestRoutesReachTheReport(t *testing.T) {
	t.Parallel()

	r := routed(t)
	id := read(t, r)

	h, ok := hostLine(id, "rates.example.test")
	if !ok || h.Calls == 0 || h.Routed == 0 {
		t.Errorf("rates.example.test = %+v (found %t), want calls and routed counts:\n%s", h, ok, r.Stdout)
	}

	offScript := false

	for _, host := range id.Hosts {
		offScript = offScript || host.OffScript > 0
	}

	if !offScript {
		t.Error("no host counts the faulted run's off-script call")
	}

	project := audit.Fixture(t)
	unknown := project.Write(t, "unknown-routes.json", `{"routes": [{"path": "/x", "stauts": 200}]}`)

	refused := audit.Run(t, audit.Invocation{
		Project: &project, Args: project.Args("check", nil, "--routes", unknown),
		Expect: audit.NoDocker,
	})
	if refused.ExitCode != report.ExitSetupError || !strings.Contains(refused.Stderr+refused.Stdout, "stauts") ||
		!strings.Contains(refused.Stderr+refused.Stdout, filepath.Base(unknown)) {
		t.Errorf("a routes file with an unknown key exits %d, want 3 naming the key:\n%s", refused.ExitCode,
			refused.Stderr)
	}
}

// discoveryOnly is a check that discovers the toy's consumers and checks none: --consumer names no
// consumer.
func discoveryOnly(t *testing.T, project audit.Project, overlays []string, extra ...string) identity.Identity {
	t.Helper()

	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions,
		Args: project.Args("check", overlays, append(extra, "--consumer", "nosuch")...),
	})

	return read(t, r)
}

func TestAProfileRendersItsServices(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	roles := project.Overlay("roles")

	without := discoveryOnly(t, project, []string{roles})
	with := discoveryOnly(t, project, []string{roles}, "--profile", "extra")

	inputsWithout, inputsWith := strings.Join(
		row(without, "compose.yaml"),
		"\n",
	), strings.Join(
		row(with, "compose.yaml"),
		"\n",
	)

	if strings.Contains(inputsWithout, "reporting") || strings.Contains(inputsWithout, "extra") {
		t.Errorf("without --profile, the inputs row names the profile:\n%s", inputsWithout)
	}

	if !strings.Contains(inputsWith, "reporting") || !strings.Contains(inputsWith, "extra") {
		t.Errorf("with --profile extra, the inputs row does not name it and its service:\n%s", inputsWith)
	}
}

// overrideFile is an x-stutter file declaring the line dependency's role.
const overrideFile = "x-stutter:\n  roles:\n    line: other\n"

func TestAnOverrideFileRendersItsDeclarations(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	override := project.Write(t, "stutter.override.yaml", overrideFile)

	id := discoveryOnly(t, project, []string{override})

	inputs := row(id, "compose.yaml")
	joined := strings.Join(inputs, "\n")

	base, over := strings.Index(joined, "compose.yaml"), strings.Index(joined, "stutter.override.yaml")
	if base < 0 || over < 0 || base > over {
		t.Errorf("the inputs row does not name both files in order:\n%s", joined)
	}

	declared := row(id, "x-stutter")
	if declared == nil || !strings.Contains(strings.Join(declared, "\n"), "stutter.override.yaml") {
		t.Errorf("no declaration names the override and its file: %v", id.Rows)
	}

	if bare := row(read(t, nosuch(t)), "x-stutter"); bare != nil {
		t.Errorf("without the override, a declaration renders: %v", bare)
	}
}

func TestTimingFlagsRenderAsUsed(t *testing.T) {
	t.Parallel()

	r := toyRun(t, "check", nil, "--consumer", idempotent, "--startup", "40s", "--quiesce",
		"150ms", "--drain", "30s")
	declared := strings.Join(row(read(t, r), "--startup"), "\n")

	for _, flag := range []string{"--startup 40s", "--quiesce 150ms", "--drain 30s"} {
		if !strings.Contains(declared, flag) {
			t.Errorf("the declarations do not render %q as used:\n%s", flag, declared)
		}
	}

	floor := toyRun(t, "check", nil, "--drain", "1ms")
	if floor.ExitCode != report.ExitSetupError || !strings.Contains(floor.Stdout+floor.Stderr, "floor") {
		t.Errorf("--drain 1ms exits %d, want 3 naming the floor:\n%s", floor.ExitCode, floor.Stdout)
	}
}

func TestParseInputsRenderInTheHeader(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	gated := project.Write(t, "variants/gated-target.yaml", "services:\n  app:\n    profiles: [extra]\n")
	project.Write(t, ".env", "COMPOSE_PROFILES=extra\nCOMPOSE_FILE=compose.yaml\n")

	r := audit.Run(t, audit.Invocation{
		Project: &project, Dir: project.Dir, Expect: audit.Provisions,
		Args: []string{
			"check", "--compose", "compose.yaml", "--compose", gated, "--service", "app", "--stream", "ORDERS",
			"--corpus", "messages", "--consumer", "nosuch",
		},
	})
	inputs := strings.Join(row(read(t, r), "compose.yaml"), "\n")

	for _, want := range []string{"compose.yaml", "COMPOSE_PROFILES", ".env"} {
		if !strings.Contains(inputs, want) {
			t.Errorf("the inputs row does not render %q:\n%s", want, inputs)
		}
	}

	broken := audit.Fixture(t)
	sentinel := "sentinelcompose" + strings.ReplaceAll(t.Name(), "/", "")
	bad := broken.Write(t, "variants/broken.yaml",
		"services:\n  app:\n    mem_limit: "+sentinel+"\n")

	refused := audit.Run(t, audit.Invocation{
		Project: &broken, Args: broken.Args("check", []string{bad}),
		Expect: audit.NoMutation,
	})
	if refused.ExitCode != report.ExitSetupError {
		t.Errorf("a compose error exits %d, want 3", refused.ExitCode)
	}

	if strings.Contains(refused.Stdout+refused.Stderr, sentinel) {
		t.Error("the value compose echoed in its error reached the output")
	}

	if !strings.Contains(refused.Stdout+refused.Stderr, "docker compose") {
		t.Errorf("no command to reproduce the compose error is printed:\n%s", refused.Stderr)
	}
}

func TestEveryRoleButAttachedIsClassified(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	id := discoveryOnly(t, project, []string{project.Overlay("roles")}, "--profile", "extra")
	deps := row(id, "("+string(compose.RoleBus)+")")

	models := []string{"bus", "db", "migrate", "line", "line-seed", "notifier", "spare", "reporting"}
	t.Logf("dependency lines=%d model services besides the target=%d", len(deps)-1, len(models))

	if len(deps)-1 != len(models) {
		t.Errorf(
			"the dependency row lists %d services, want %d:\n%s",
			len(deps)-1,
			len(models),
			strings.Join(deps, "\n"),
		)
	}

	roles := []compose.Role{
		compose.RoleBus, compose.RoleDatastore, compose.RoleJob, compose.RoleOther, compose.RoleSibling,
		compose.RoleUnused,
	}

	for _, role := range roles {
		if !slices.ContainsFunc(deps, func(line string) bool { return strings.Contains(line, "("+string(role)+")") }) {
			t.Errorf("no service is classified %s:\n%s", role, strings.Join(deps, "\n"))
		}
	}
}

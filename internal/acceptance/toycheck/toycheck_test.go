package toycheck_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/compose"
	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/provision"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
	"github.com/Wintersta7e/stutter/internal/report"
)

// headerRows is how many rows a compose report's header has.
const headerRows = 13

// busImage is the bus the project names and Stutter's own server replaces.
const busImage = "nats:2.14-alpine"

// caPath is where every target container finds the check's CA.
const caPath = "/etc/stutter/ca.pem"

// The toy's started dependencies.
const (
	dbService   = "db"
	lineService = "line"
)

func TestCheckAComposeService(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	got := parsed(t).WithExit(state.result.ExitCode)

	if want := audit.ToyIdentity(); got.Text() != want.Text() {
		t.Errorf("identity:\n%s\nwant:\n%s", got.Text(), want.Text())
	}

	if state.result.ExitCode != report.ExitFail {
		t.Errorf("exit = %d, want %d", state.result.ExitCode, report.ExitFail)
	}

	t.Logf("header rows=%d", len(got.Rows))

	if len(got.Rows) != headerRows {
		t.Errorf("header rows = %d, want %d: %v", len(got.Rows), headerRows, got.Rows)
	}

	if want := hostMode(t); got.Mode != want {
		t.Errorf("host mode = %q, want %q for this engine", got.Mode, want)
	}

	pulls := 0

	for _, c := range state.result.Recorder.Calls() {
		if strings.HasSuffix(c.Path, "/images/create") && strings.HasPrefix(c.Query.Get("fromImage"), "nats") {
			pulls++
		}
	}

	for _, argv := range state.result.Argv {
		if slices.Contains(argv, "pull") &&
			slices.ContainsFunc(argv, func(a string) bool { return strings.Contains(a, busImage) }) {
			pulls++
		}
	}

	t.Logf("pulls of %s=%d", busImage, pulls)

	if pulls != 0 {
		t.Errorf("the bus image was pulled %d times; Stutter's own server stands in for it", pulls)
	}
}

func TestEveryDiscoveredConsumerLandsInOneBucket(t *testing.T) {
	t.Parallel()

	id := parsed(t)

	sum := 0
	for _, n := range id.Buckets {
		sum += n
	}

	t.Logf("bucket sum=%d discovered=%d consumers=%d", sum, id.Discovered, len(id.Consumers))

	if sum != id.Discovered || id.Discovered != 6 || len(id.Consumers) != 6 {
		t.Errorf("bucket sum %d, discovered %d, consumers %d: want 6 of each", sum, id.Discovered, len(id.Consumers))
	}
}

func TestAnUnadmittingConsumerIsNotCovered(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	id := parsed(t)

	at := slices.IndexFunc(id.Consumers, func(c identity.Consumer) bool { return c.Name == uncovered })
	if at < 0 || id.Consumers[at].Bucket != report.BucketNotCovered {
		t.Fatalf("consumers = %+v, want %s not covered", id.Consumers, uncovered)
	}

	if reason := blockDetail(state.result.Stdout, uncovered); reason == "" {
		t.Error("the not-covered block gives no reason")
	}

	runs, err := identity.RunLines(state.result.Stderr)
	if err != nil {
		t.Fatal(err)
	}

	named := 0

	for _, r := range runs {
		if r.Consumer == uncovered {
			named++
		}
	}

	t.Logf("run lines=%d naming %s=%d", len(runs), uncovered, named)

	if named != 0 {
		t.Errorf("%d runs were made for a consumer no message reaches", named)
	}
}

// blockDetail is the first detail line of the block whose head names consumer.
func blockDetail(stdout, consumer string) string {
	lines := strings.Split(stdout, "\n")

	for index, line := range lines {
		if strings.Contains(line, " "+consumer+" ") && !strings.HasPrefix(line, " ") && index+1 < len(lines) {
			return strings.TrimSpace(lines[index+1])
		}
	}

	return ""
}

// cleanRun reads a checked consumer's "Clean run" figures off its block: messages and deliveries.
var cleanRun = regexp.MustCompile(`(\d+) messages? delivered (\d+) times?`)

func TestTheSecondConsumerGetsEveryAdmittedMessage(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	id := parsed(t)

	for _, c := range id.Consumers {
		if !slices.Contains(checkedConsumers(), c.Name) {
			continue
		}

		block := blockOf(state.result.Stdout, c.Name)

		m := cleanRun.FindStringSubmatch(block)
		if m == nil {
			t.Errorf("%s: no clean-run line in its block:\n%s", c.Name, block)

			continue
		}

		// At least once: a handler slower than the first redelivery deadline, as on a loaded host, is
		// redelivered by the bus, and the clean run then counts both deliveries.
		delivered, err := strconv.Atoi(m[2])
		if err != nil || delivered < c.Admitted {
			t.Errorf("%s: the clean run delivered %s times, want every admitted message at least once: %d", c.Name,
				m[2], c.Admitted)
		}
	}
}

// blockOf is the block whose head names consumer, up to the next block or finding.
func blockOf(stdout, consumer string) string {
	lines := strings.Split(stdout, "\n")
	start := -1

	for index, line := range lines {
		head := !strings.HasPrefix(line, " ") && strings.Contains(line, " "+consumer+" ") &&
			strings.Contains(line, " admitted")

		switch {
		case head:
			start = index
		case start >= 0 && index > start && !strings.HasPrefix(line, " ") && line != "" &&
			strings.Contains(line, " admitted"):
			return strings.Join(lines[start:index], "\n")
		default:
		}
	}

	if start < 0 {
		return ""
	}

	return strings.Join(lines[start:], "\n")
}

func TestEveryCheckedConsumerRendersCoverage(t *testing.T) {
	t.Parallel()

	id := parsed(t)

	for _, name := range checkedConsumers() {
		lines := 0

		for _, c := range id.Coverage {
			if c.Consumer != name {
				continue
			}

			lines++

			if c.Attempted+c.Unexpressed+c.CutByBudget != c.Pairs {
				t.Errorf("%s %s: %d attempted + %d unexpressed + %d cut != %d pairs", name, c.Fault, c.Attempted,
					c.Unexpressed, c.CutByBudget, c.Pairs)
			}

			if c.Fault == "reorder" && (!c.Legal || c.Attempted != 0) {
				t.Errorf("%s reorder: legal=%t attempted=%d, want legal and not attempted", name, c.Legal, c.Attempted)
			}
		}

		if lines != 4 {
			t.Errorf("%s renders %d coverage lines, want 4", name, lines)
		}
	}
}

func TestStdoutIsDiffableAndStderrTimesEveryRun(t *testing.T) {
	t.Parallel()

	r := sharedToy(t).result

	scrubbed := map[string]string{"check ID": r.CheckID, "private path": r.PrivateDir, "elapsed": "elapsed="}
	for what, text := range scrubbed {
		n := strings.Count(r.Stdout, text)
		t.Logf("%s in stdout=%d", what, n)

		if text == "" || n != 0 {
			t.Errorf("stdout carries the %s %d times (value %q)", what, n, text)
		}
	}

	runs, err := identity.RunLines(r.Stderr)
	if err != nil {
		t.Fatal(err)
	}

	t.Logf("run lines=%d", len(runs))

	if len(runs) == 0 {
		t.Fatal("stderr carries no run line")
	}

	for _, run := range runs {
		if run.Elapsed <= 0 {
			t.Errorf("run %+v carries no elapsed time", run)
		}
	}
}

func TestAComposeSecretNeverReachesOutput(t *testing.T) {
	t.Parallel()

	r := sharedToy(t).result
	scanned := len(r.Stdout) + len(r.Stderr)

	t.Logf("bytes scanned=%d", scanned)

	if scanned == 0 {
		t.Fatal("nothing was scanned")
	}

	if hits := strings.Count(r.Stdout, r.Sentinel) + strings.Count(r.Stderr, r.Sentinel); hits != 0 {
		t.Errorf("the compose secret reached the output %d times", hits)
	}
}

func TestAHeaderKeyedGuardPassesThroughTheBinary(t *testing.T) {
	t.Parallel()

	id := parsed(t)

	at := slices.IndexFunc(id.Consumers, func(c identity.Consumer) bool { return c.Name == headerguard })
	if at < 0 || id.Consumers[at].Bucket != report.BucketPass {
		t.Fatalf("%s is not PASS: %+v", headerguard, id.Consumers)
	}

	if !slices.ContainsFunc(id.Coverage, func(c identity.Coverage) bool {
		return c.Consumer == headerguard && c.Fault == "duplicate" && c.Attempted > 0
	}) {
		t.Errorf("%s passed without a duplicate delivery attempted", headerguard)
	}
}

// corpusCounts reads the corpus row's detail: messages, sidecars, skipped.
var corpusCounts = regexp.MustCompile(`^(\d+)\D+(\d+)\D+(\d+)\D*$`)

func TestTheStreamAndFilesRenderInTheReport(t *testing.T) {
	t.Parallel()

	id := parsed(t)

	var row []string

	for label, lines := range id.Rows {
		if strings.Contains(strings.Join(lines, "\n"), "ORDERS") && len(lines) > 1 &&
			corpusCounts.MatchString(lines[1]) {
			t.Logf("corpus row %s %v", label, lines)
			row = lines
		}
	}

	if row == nil {
		t.Fatalf("no header row names the stream ORDERS with its counts: %v", id.Rows)
	}

	if m := corpusCounts.FindStringSubmatch(row[1]); m[1] != "5" || m[2] != "1" || m[3] != "1" {
		t.Errorf("corpus counts %v, want 5 messages, 1 sidecar, 1 skipped", m[1:])
	}

	for _, f := range id.Findings {
		if len(f.Files) != len(f.Repro) || len(f.Repro) == 0 {
			t.Errorf("%s %s: repro %v names files %v, want one file per message", f.Consumer, f.Fault, f.Repro, f.Files)
		}
	}
}

func TestTheCorpusIsReadOnlyThroughTheBinary(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)

	t.Logf("corpus before=%s after=%s", state.corpusBefore, state.corpusAfter)

	if state.corpusBefore == "" || state.corpusBefore != state.corpusAfter {
		t.Error("the corpus directory changed during the check")
	}
}

func TestAServiceVisibleNameHoldsDeterminism(t *testing.T) {
	t.Parallel()

	id := parsed(t)

	for _, gate := range []report.Gate{report.GateObservation, report.GateDeterminism} {
		if held, named := id.Gates[idempotent+" "+string(gate)]; !named || !held {
			t.Errorf("%s %s: held=%t named=%t, want held", idempotent, gate, held, named)
		}
	}
}

func TestEveryBindIsReadOnlyThroughTheBinary(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	binds := 0

	for _, in := range state.result.Recorder.InspectsOf("", dockertest.PhaseCreate) {
		c := decode(t, in)

		for _, m := range c.HostConfig.Mounts {
			if m.Type != "bind" {
				continue
			}

			binds++

			if !m.ReadOnly || m.BindOptions == nil || !m.BindOptions.ReadOnlyForceRecursive {
				t.Errorf("%s (%s): bind %s → %s is writable or not recursively read-only", c.Name, c.kind(),
					m.Source, m.Target)
			}
		}
	}

	t.Logf("binds inspected=%d", binds)

	if binds == 0 {
		t.Error("binds inspected=0: no bind was read back")
	}

	// The decoys plant one sentinel there before the check; the service's own write must not land.
	for _, entry := range state.sharedAfter {
		if !slices.Contains(state.sharedBefore, entry) && entry != audit.SharedDecoy {
			t.Errorf("shared/ gained %s during the check: %v before, %v after", entry, state.sharedBefore,
				state.sharedAfter)
		}
	}
}

func TestNoAnonymousVolumeSurvivesTheToy(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)

	t.Logf("anonymous volumes=%d gone=%d", state.anonymous, state.anonymousGone)

	if state.anonymous == 0 {
		t.Fatal("no anonymous volume was created: the target's image volume never reached a container")
	}

	if state.anonymousGone != state.anonymous {
		t.Errorf("%d of %d anonymous volumes survived the check", state.anonymous-state.anonymousGone,
			state.anonymous)
	}
}

// teardownLine is AUDIT-4's count line for one resource type.
var teardownLine = regexp.MustCompile(`(?m)^teardown (\S+) created=\d+ removed=\d+ kept=\d+ failed=\d+$`)

func TestEveryComposeCommandPrintsItsAuditCount(t *testing.T) {
	t.Parallel()

	stderr := sharedToy(t).result.Stderr
	counts := teardownLine.FindAllStringSubmatch(stderr, -1)

	t.Logf("teardown count lines=%d", len(counts))

	if len(counts) == 0 {
		t.Fatal("stderr carries no teardown count line")
	}

	for _, prefix := range []string{"listed ", "leftover "} {
		if n := strings.Count("\n"+stderr, "\n"+prefix); n != 0 {
			t.Errorf("stderr lists %d resources as %q after a check that kept nothing", n, strings.TrimSpace(prefix))
		}
	}
}

func TestEveryRunContainerUsesThePinnedImage(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	targets := inspectsOf(t, rules.KindTarget)

	images := map[string]bool{}
	for _, c := range targets {
		images[c.Image] = true
	}

	t.Logf("target creates=%d images=%d", len(targets), len(images))

	if len(targets) == 0 || len(images) != 1 {
		t.Errorf(
			"target creates=%d over %d images, want every one from the one pinned image",
			len(targets),
			len(images),
		)
	}

	firstCreate := -1
	after := map[string]int{"pull": 0, "build": 0}

	for _, c := range state.result.Recorder.Calls() {
		if c.Kind == string(rules.KindTarget) && firstCreate < 0 {
			firstCreate = c.Seq
		}

		if firstCreate < 0 || c.Seq <= firstCreate {
			continue
		}

		switch {
		case strings.HasSuffix(c.Path, "/images/create"):
			after["pull"]++
		case strings.HasSuffix(c.Path, "/build"):
			after["build"]++
		default:
		}
	}

	t.Logf("after the first target create: pulls=%d builds=%d", after["pull"], after["build"])

	if after["pull"]+after["build"] != 0 {
		t.Errorf("images were pulled or built after the first target create: %v", after)
	}
}

func TestAPlainComposeCheckLeavesNothing(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)

	if _, err := os.Stat(state.result.PrivateDir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the check's private directory %s is still present: %v", state.result.PrivateDir, err)
	}

	var ledgers []string

	walkErr := filepath.WalkDir(stateDir, func(path string, entry fs.DirEntry, err error) error {
		if err == nil && !entry.IsDir() {
			ledgers = append(ledgers, path)
		}

		return err
	})
	if walkErr != nil {
		t.Fatalf("walk the state directory: %v", walkErr)
	}

	t.Logf("files left in the state directory=%d", len(ledgers))

	if len(ledgers) != 0 {
		t.Errorf("the state directory still holds %v after a check that kept nothing", ledgers)
	}

	r := audit.Run(t, audit.Invocation{Args: []string{"clean"}, StateDir: stateDir, Expect: audit.NoMutation})
	if r.ExitCode != 0 {
		t.Errorf("clean over the empty state exits %d, want 0\n%s", r.ExitCode, r.Stderr)
	}
}

func TestTheComposeTopologyReadsBack(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	networks := state.result.Recorder.Created().Networks

	t.Logf("networks created=%d target starts read=%d", len(networks), len(state.targetStarts))

	if len(networks) != 2 || len(state.targetStarts) == 0 {
		t.Fatalf("networks created=%d starts read=%d, want 2 networks and at least one start", len(networks),
			len(state.targetStarts))
	}

	service := serviceNetwork(t, state.targetStarts[0])
	checkSubnets(t, state.targetStarts[0])

	relays, stub := relayIDs(t)

	var first []string

	for index, start := range state.targetStarts {
		members := relayMembers(t, start.networks[service.Name], relays)
		if index == 0 {
			first = members
		}

		if !slices.Equal(members, first) {
			t.Errorf("start %d: service-network relays %v, want the first start's %v", index, members, first)
		}

		checkTarget(t, start, start.networks[service.Name], stub)
	}
}

// relayIDs are the check's relay containers and, among them, the stub relay: the one that stands
// for no service.
func relayIDs(t *testing.T) (map[string]bool, string) {
	t.Helper()

	relays := map[string]bool{}
	stub := ""

	for _, c := range inspectsOf(t, rules.KindRelay) {
		relays[c.ID] = true

		if c.Config.Labels[rules.LabelService] == "" {
			stub = c.ID
		}
	}

	if stub == "" {
		t.Error("no relay stands for no service: the stub relay is missing")
	}

	return relays, stub
}

// serviceNetwork is the internal network a target start is on.
func serviceNetwork(t *testing.T, start targetStart) networkInspect {
	t.Helper()

	for _, n := range start.networks {
		if n.EnableIPv6 {
			t.Errorf("network %s has IPv6 enabled", n.Name)
		}

		if n.Internal {
			return n
		}
	}

	t.Fatalf("the target is on no internal network: %v", start.networks)

	return networkInspect{}
}

// checkSubnets fails on a network whose subnet is not a /24 of the selector's range.
func checkSubnets(t *testing.T, start targetStart) {
	t.Helper()

	pool := netip.MustParsePrefix("172.16.0.0/12")

	for _, n := range start.networks {
		for _, c := range n.IPAM.Config {
			prefix, err := netip.ParsePrefix(c.Subnet)
			if err != nil || prefix.Bits() != 24 || !pool.Contains(prefix.Addr()) {
				t.Errorf("network %s subnet %q is not a /24 of %s", n.Name, c.Subnet, pool)
			}
		}
	}
}

// relayMembers are the service network's members just before a target start — relays only — sorted.
func relayMembers(t *testing.T, n networkInspect, relays map[string]bool) []string {
	t.Helper()

	members := make([]string, 0, len(n.Containers))

	for id, m := range n.Containers {
		if !relays[id] {
			t.Errorf("service network %s holds %s before the target starts; only relays may be on it", n.Name, m.Name)
		}

		members = append(members, id)
	}

	slices.Sort(members)

	if len(members) < 2 {
		t.Errorf("service network %s holds %d relays, want the stub relay and a dependency's", n.Name, len(members))
	}

	return members
}

// checkTarget fails on a target that fixes its own address, publishes a port, or resolves names
// through anything but the stub relay.
func checkTarget(t *testing.T, start targetStart, service networkInspect, stub string) {
	t.Helper()

	c := start.container
	if len(c.HostConfig.PortBindings) != 0 {
		t.Errorf("target %s publishes %v", c.Name, c.HostConfig.PortBindings)
	}

	for name, e := range c.NetworkSettings.Networks {
		if e.IPAMConfig != nil && e.IPAMConfig.IPv4Address != "" {
			t.Errorf("target %s fixes its address %s on %s", c.Name, e.IPAMConfig.IPv4Address, name)
		}
	}

	stubAddress, _, _ := strings.Cut(service.Containers[stub].IPv4Address, "/")

	if len(c.HostConfig.DNS) != 1 || c.HostConfig.DNS[0] != stubAddress {
		t.Errorf("target %s resolves through %v, want the stub relay's %s", c.Name, c.HostConfig.DNS, stubAddress)
	}
}

// ephemeralFloor is the lowest port the kernel hands out for an outgoing connection, and 49152.
func ephemeralFloor(t *testing.T) int {
	t.Helper()

	floor := 49152

	content, err := os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range")
	if err == nil {
		if low, convErr := strconv.Atoi(strings.Fields(string(content))[0]); convErr == nil {
			floor = min(floor, low)
		}
	}

	return floor
}

func TestNoPortBindingIsAWildcard(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	floor := ephemeralFloor(t)
	bindings := 0

	started := map[string]containerInspect{}
	for _, in := range state.result.Recorder.InspectsOf("", dockertest.PhaseStart) {
		started[in.ID] = decode(t, in)
	}

	for _, in := range state.result.Recorder.InspectsOf("", dockertest.PhaseCreate) {
		c := decode(t, in)

		for port, list := range c.HostConfig.PortBindings {
			for _, b := range list {
				bindings++

				checkBinding(t, c, started[in.ID], port, b, floor)
			}
		}
	}

	t.Logf("port bindings=%d (ephemeral floor %d)", bindings, floor)

	if bindings == 0 {
		t.Error("port bindings=0: no dependency published a port")
	}
}

// checkBinding fails on a binding that is a wildcard, left to the engine, above the floor, or read
// back as something else after the start.
func checkBinding(t *testing.T, c, started containerInspect, port string, b portBinding, floor int) {
	t.Helper()

	hostPort, err := strconv.Atoi(b.HostPort)

	switch {
	case b.HostIP != "127.0.0.1":
		t.Errorf("%s publishes %s on %q", c.Name, port, b.HostIP)
	case err != nil || hostPort == 0:
		t.Errorf("%s leaves %s's host port to the engine", c.Name, port)
	case hostPort >= floor:
		t.Errorf("%s publishes %s on %d, not below the ephemeral floor %d", c.Name, port, hostPort, floor)
	default:
	}

	if started.ID == "" {
		return
	}

	back := started.NetworkSettings.Ports[port]
	if len(back) == 0 || back[0].HostPort != b.HostPort {
		t.Errorf("%s: %s reads back as %v after its start, want %s", c.Name, port, back, b.HostPort)
	}
}

func TestVarzFromTheTargetRecordsNothing(t *testing.T) {
	t.Parallel()

	id := parsed(t)

	if id.Discovered == 0 {
		t.Fatal("the check reached no verdict, so the service never got past its monitor check")
	}

	for _, f := range id.Findings {
		if strings.Contains(f.Mutated, "8222") {
			t.Errorf("an effect names the monitor port: %s", f.Mutated)
		}
	}
}

func TestTheTargetIsRebuiltIdenticallyEveryStart(t *testing.T) {
	t.Parallel()

	targets := inspectsOf(t, rules.KindTarget)

	t.Logf("target starts compared=%d", len(targets))

	if len(targets) < 2 {
		t.Fatalf("starts compared=%d, want at least 2", len(targets))
	}

	first := rebuilt(targets[0])

	for _, c := range targets[1:] {
		if got := rebuilt(c); got != first {
			t.Errorf("target %s is rebuilt as %q, want every start as %q", c.Name, got, first)
		}
	}
}

// rebuilt is what a target start must carry the same every time: its hostname, its resolver and its
// aliases on every network.
func rebuilt(c containerInspect) string {
	names := sortedKeys(c.NetworkSettings.Networks)
	parts := make([]string, 0, 2+len(names))
	parts = append(parts, "hostname="+c.Config.Hostname, "dns="+strings.Join(c.HostConfig.DNS, ","))

	for _, name := range names {
		aliases := slices.Clone(c.NetworkSettings.Networks[name].Aliases)
		slices.Sort(aliases)
		parts = append(parts, "aliases="+strings.Join(aliases, ","))
	}

	return strings.Join(parts, " ")
}

// sortedKeys are a map's keys, sorted.
func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}

	slices.Sort(keys)

	return keys
}

func TestEveryTargetContainerKeepsOneHostname(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	targets := inspectsOf(t, rules.KindTarget)

	hostnames := map[string]bool{}

	for _, c := range targets {
		hostnames[c.Config.Hostname] = true

		if strings.Contains(c.Config.Hostname, state.result.CheckID) ||
			slices.ContainsFunc(
				c.Config.Env,
				func(e string) bool { return strings.Contains(e, state.result.CheckID) },
			) {
			t.Errorf("target %s carries the check ID in its hostname or environment", c.Name)
		}
	}

	t.Logf("targets=%d hostnames=%d", len(targets), len(hostnames))

	if len(targets) == 0 || len(hostnames) != 1 {
		t.Errorf("targets=%d over %d hostnames, want one hostname for all", len(targets), len(hostnames))
	}
}

func TestDependencyContainersHoldOnlyLedgeredStorage(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	explicit := explicitVolumes(state.result)

	kinds := []rules.Kind{rules.KindSeed, rules.KindVerifier, rules.KindRestore, rules.KindJob, rules.KindHelper}
	for _, kind := range kinds {
		containers := inspectsOf(t, kind)
		t.Logf("kind %s containers inspected at create=%d", kind, len(containers))

		exercised := kind == rules.KindSeed || kind == rules.KindRestore || kind == rules.KindJob
		if exercised && len(containers) == 0 {
			t.Errorf("kind %s: no container, though the toy seeds, restores and runs jobs", kind)
		}

		for _, c := range containers {
			for _, m := range c.Mounts {
				switch {
				case m.Type == "volume" && !slices.Contains(explicit, m.Name) && kind != rules.KindJob:
					t.Errorf("%s %s mounts volume %s that no labelled create made", kind, c.Name, m.Name)
				case m.Type == "bind" && m.RW:
					t.Errorf("%s %s binds %s writable", kind, c.Name, m.Source)
				default:
				}
			}
		}
	}
}

func TestTheMigrateJobSucceedsFirstTime(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	jobs := inspectsOf(t, rules.KindJob)

	services := map[string]int{}
	for _, c := range jobs {
		services[c.Config.Labels[rules.LabelService]]++
	}

	t.Logf("job containers=%d by service=%v", len(jobs), services)

	for _, service := range []string{"migrate", "line-seed"} {
		if services[service] != 1 {
			t.Errorf("job %s ran in %d containers, want exactly 1", service, services[service])
		}
	}

	starts := map[string]int{}

	for _, c := range state.result.Recorder.Calls() {
		if c.Method == http.MethodPost && strings.HasSuffix(c.Path, "/start") {
			for _, target := range c.Targets {
				starts[target]++
			}
		}
	}

	for _, c := range jobs {
		if starts[c.ID] > 1 || c.RestartCount != 0 {
			t.Errorf("job container %s started %d times", c.Name, starts[c.ID])
		}
	}
}

func TestRestoresComeFromTheSnapshot(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	snapshots := map[string]bool{}

	for _, c := range state.result.Recorder.Calls() {
		if strings.HasSuffix(c.Path, "/commit") && c.Created != "" {
			snapshots[c.Created] = true
		}
	}

	restores := inspectsOf(t, rules.KindRestore)
	starts := len(inspectsOf(t, rules.KindTarget))
	byService := map[string][]containerInspect{}

	for _, c := range restores {
		byService[c.Config.Labels[rules.LabelService]] = append(byService[c.Config.Labels[rules.LabelService]], c)

		if !snapshots[c.Image] {
			t.Errorf("restore %s runs image %s, which no commit made", c.Name, c.Image)
		}
	}

	t.Logf("target starts=%d snapshots=%d restores by service=%v", starts, len(snapshots), countsOf(byService))

	for _, service := range []string{dbService, lineService} {
		if len(byService[service]) < starts {
			t.Errorf("%s restored %d times for %d target starts", service, len(byService[service]), starts)
		}

		if len(byService[service]) > 0 {
			first := rebuilt(byService[service][0])
			for _, c := range byService[service][1:] {
				if got := rebuilt(c); got != first {
					t.Errorf("%s restore %s carries %q, want %q", service, c.Name, got, first)
				}
			}
		}
	}
}

// countsOf is how many containers each service has.
func countsOf(m map[string][]containerInspect) map[string]int {
	out := map[string]int{}
	for k, v := range m {
		out[k] = len(v)
	}

	return out
}

func TestEveryStartedServiceHasASeedRecord(t *testing.T) {
	t.Parallel()

	id := parsed(t)
	records := []string{
		dbService + " (" + provision.PathPostgres + ")", lineService + " (" + provision.PathOther + ")",
	}

	// The seed row is the one naming the datastore's restore path; another row names the line server
	// by the same words, as the route it is reached by.
	var seeds []string

	for _, lines := range id.Rows {
		var row []string

		for _, line := range lines[1:] {
			for _, record := range records {
				if strings.HasPrefix(line, record) {
					row = append(row, strings.Fields(record)[0])
				}
			}
		}

		if slices.Contains(row, dbService) {
			seeds = append(seeds, row...)
		}
	}

	slices.Sort(seeds)
	t.Logf("seed records=%v started dependencies=%v", seeds, []string{dbService, lineService})

	if !slices.Equal(seeds, []string{dbService, lineService}) {
		t.Errorf("seed records %v, want one for each started dependency: db, line", seeds)
	}
}

// serviceKinds are the kinds of container that run the service under test: every run's target, the
// probe start and discovery.
func serviceKinds() []string {
	return []string{string(rules.KindTarget), string(rules.KindProbe), string(rules.KindDiscovery)}
}

// fromPrivateDir reports whether a bind source is path in the check's private directory: as given,
// or as Docker Desktop reports a bind behind another mount, by the SHA-256 of the source path.
func fromPrivateDir(source, privateDir, name string) bool {
	path := filepath.Join(privateDir, name)
	sum := sha256.Sum256([]byte(path))

	return source == path || filepath.Base(source) == hex.EncodeToString(sum[:])
}

func TestTheCAIsMountedIntoTargetContainersOnly(t *testing.T) {
	t.Parallel()

	state := sharedToy(t)
	inspected := 0

	for _, in := range state.result.Recorder.InspectsOf("", dockertest.PhaseCreate) {
		c := decode(t, in)
		mounts := 0

		for _, m := range c.HostConfig.Mounts {
			if m.Target == caPath {
				mounts++

				if !m.ReadOnly || !fromPrivateDir(m.Source, state.result.PrivateDir, "ca.pem") {
					t.Errorf("%s mounts the CA from %s, read-only=%t", c.Name, m.Source, m.ReadOnly)
				}
			}
		}

		if !slices.Contains(serviceKinds(), c.kind()) {
			if mounts != 0 {
				t.Errorf("%s (%s) mounts the CA; only the service under test's containers may", c.Name, c.kind())
			}

			continue
		}

		inspected++

		if mounts != 1 {
			t.Errorf("%s mounts the CA %d times, want once", c.Name, mounts)
		}

		for _, variable := range compose.CAVariables() {
			if !slices.Contains(c.Config.Env, variable+"="+caPath) {
				t.Errorf("%s does not set %s to the CA", c.Name, variable)
			}
		}
	}

	t.Logf("service containers inspected=%d", inspected)

	if inspected == 0 {
		t.Error("service containers inspected=0")
	}
}

// decode reads a recorder read-back.
func decode(t *testing.T, in dockertest.Inspect) containerInspect {
	t.Helper()

	var c containerInspect
	if err := json.Unmarshal(in.Raw, &c); err != nil {
		t.Fatalf("decode %s: %v", in.ID, err)
	}

	return c
}

package deletion_test

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/provision"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
	"github.com/Wintersta7e/stutter/internal/report"
	"github.com/Wintersta7e/stutter/internal/testgate"
)

func TestMain(m *testing.M) {
	dockertest.Main(m)
}

// Words several tests use.
const (
	cleanCommand   = "clean"
	checkFlag      = "--check"
	consumerFlag   = "--consumer"
	plantedName    = "planted"
	appService     = "app"
	invocationLog  = "invocation.log"
	callKind       = "call"
	secretVariable = "TOY_SENTINEL"
)

var (
	// keptRun is one toy check with --keep and the user's own stack planted around it; kept is what
	// was read of it before a dry run and a clean, and what those did.
	keptRun audit.Once
	kept    keptState
	// failedRun is one toy check whose service exits at startup.
	failedRun audit.Once
)

// keptState is what the kept check left, read before the clean, and what the clean did.
//
// Field order is dictated by govet's fieldalignment check, not by reading order.
type keptState struct {
	files      map[string]string
	busDirs    map[provision.HostName]bool
	multiLine  string
	containers []containerState
	logLines   []logLine
	ledgerOps  []string
	snapshots  []string
	// storesInside and storesOutside are the bus stores under TMPDIR, by where they lie.
	storesInside  []string
	storesOutside []string
	listing       dockertest.Listing
	afterDry      dockertest.Listing
	afterClean    dockertest.Listing
	result        audit.Result
	dryRun        audit.Result
	clean         audit.Result
}

// Engine and log shapes the tests read, under their writers' own field names.
type (
	labels struct {
		Labels map[string]string `json:"Labels"` //nolint:tagliatelle // the engine's own field name.
	}
	runState struct {
		Status  string `json:"Status"`  //nolint:tagliatelle // the engine's own field name.
		Running bool   `json:"Running"` //nolint:tagliatelle // the engine's own field name.
	}
	containerState struct {
		Config labels   `json:"Config"` //nolint:tagliatelle // the engine's own field name.
		ID     string   `json:"Id"`     //nolint:tagliatelle // the engine's own field name.
		State  runState `json:"State"`  //nolint:tagliatelle // the engine's own field name.
	}
	imageState struct {
		Config labels `json:"Config"` //nolint:tagliatelle // the engine's own field name.
	}
	// logLine is one invocation-log line: a call, a hold or a host path.
	logLine struct {
		Kind string   `json:"kind"`
		Verb string   `json:"verb"`
		Argv []string `json:"argv"`
	}
	// ledgerLine is one ledger line.
	ledgerLine struct {
		Op string `json:"op"`
	}
)

// keptCheck runs the kept check once for the package, reads what it left, then dry-runs and runs a
// clean of it.
func keptCheck(t *testing.T) *keptState {
	t.Helper()

	keptRun.Do(t, func(t *testing.T) audit.Result {
		t.Helper()

		project := audit.Fixture(t)
		docker := dockertest.Require(t).Docker(t)
		kept.multiLine = multiLineSecret(t)

		r := audit.Run(t, audit.Invocation{
			Project: &project, Keep: true, PlantFull: true, Expect: audit.Provisions,
			Env:  map[string]string{secretVariable: kept.multiLine},
			Args: project.Args("check", nil, "--keep"),
		})

		kept.result = r
		kept.listing = docker.Listing(t, rules.LabelCheck+"="+r.CheckID)
		kept.files = readTree(t, r.PrivateDir)
		kept.logLines = readLog(t, filepath.Join(r.PrivateDir, invocationLog))
		kept.ledgerOps = readLedger(t, r)

		for _, id := range kept.listing.Containers {
			var c containerState
			if err := json.Unmarshal(docker.Inspect(t, dockertest.ObjectContainer, id), &c); err != nil {
				t.Fatalf("decode the kept container %s: %v", id, err)
			}

			kept.containers = append(kept.containers, c)
		}

		for _, id := range kept.listing.Images {
			var image imageState
			if err := json.Unmarshal(docker.Inspect(t, dockertest.ObjectImage, id), &image); err != nil {
				t.Fatalf("decode the kept image %s: %v", id, err)
			}

			if image.Config.Labels[rules.LabelKind] == string(rules.KindSnapshot) {
				kept.snapshots = append(kept.snapshots, id)
			}
		}

		readStores(t, r)

		kept.dryRun = audit.Run(t, audit.Invocation{
			Args: []string{cleanCommand, "--dry-run"}, StateDir: r.StateDir, Adopt: []string{r.CheckID},
			Expect: audit.NoMutation, Keep: true,
		})
		kept.afterDry = docker.Listing(t, rules.LabelCheck+"="+r.CheckID)
		kept.clean = audit.Run(t, audit.Invocation{
			Args: []string{cleanCommand, checkFlag, r.CheckID}, StateDir: r.StateDir, Adopt: []string{r.CheckID},
			Expect: audit.Provisions,
		})
		kept.afterClean = docker.Listing(t, rules.LabelCheck+"="+r.CheckID)

		return r
	})

	return &kept
}

// readStores records, before the clean removes them, which bus directories the kept check holds and
// where every bus store under its TMPDIR lies.
func readStores(t *testing.T, r audit.Result) {
	t.Helper()

	kept.busDirs = map[provision.HostName]bool{}

	for _, name := range []provision.HostName{provision.HostStore, provision.HostB0, provision.HostB1} {
		info, err := os.Stat(filepath.Join(r.PrivateDir, string(name)))
		kept.busDirs[name] = err == nil && info.IsDir()
	}

	err := filepath.WalkDir(r.TempDir, func(path string, entry fs.DirEntry, err error) error {
		switch {
		case err != nil || !entry.IsDir() || entry.Name() != "jetstream":
			return err
		case strings.HasPrefix(path, r.PrivateDir+string(os.PathSeparator)):
			kept.storesInside = append(kept.storesInside, path)
		default:
			kept.storesOutside = append(kept.storesOutside, path)
		}

		return nil
	})
	if err != nil {
		t.Fatalf("walk the kept check's TMPDIR: %v", err)
	}
}

// targetExit is the code the failed check's target exits with at startup: one no other part of a
// check prints.
const targetExit = "23"

// failedCheck runs, once for the package, a toy check whose service exits at startup.
func failedCheck(t *testing.T) audit.Result {
	t.Helper()

	return failedRun.Do(t, func(t *testing.T) audit.Result {
		t.Helper()

		project := audit.Fixture(t)
		knobs := project.Knobs(t, appService, map[string]string{"TOY_EXIT_AT": "startup", "TOY_EXIT_CODE": targetExit})

		return audit.Run(t, audit.Invocation{
			Project: &project, PlantFull: true, Expect: audit.Provisions,
			Args: project.Args("check", []string{knobs}, consumerFlag, plantedName),
		})
	})
}

// multiLineSecret is a secret that spans lines, as a certificate would, unique to this test process.
func multiLineSecret(t *testing.T) string {
	t.Helper()

	lines := make([]string, 3)

	for i := range lines {
		b := make([]byte, 8)
		if _, err := rand.Read(b); err != nil {
			t.Fatal(err)
		}

		lines[i] = "secret-line-" + hex.EncodeToString(b)
	}

	return strings.Join(lines, "\n")
}

// readTree reads every regular file under dir, by path.
func readTree(t *testing.T, dir string) map[string]string {
	t.Helper()

	files := map[string]string{}

	err := filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil || !entry.Type().IsRegular() {
			return err
		}

		// The check that wrote the directory has exited; nothing moves beneath the walk.
		content, readErr := os.ReadFile(path) //nolint:gosec // a file of a finished check's private directory.
		if readErr != nil {
			return readErr
		}

		files[path] = string(content)

		return nil
	})
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}

	return files
}

// readLog reads the invocation log's lines.
func readLog(t *testing.T, path string) []logLine {
	t.Helper()

	var lines []logLine

	for _, raw := range jsonLines(t, path) {
		var l logLine
		if err := json.Unmarshal(raw, &l); err != nil {
			t.Errorf("the invocation log holds a line that is not JSON: %v", err)

			continue
		}

		lines = append(lines, l)
	}

	return lines
}

// ledgerPath is where a check's ledger lies in its state directory.
func ledgerPath(r audit.Result) string {
	return filepath.Join(r.StateDir, "stutter", "checks", r.CheckID+".ledger")
}

// readLedger reads the ops of a check's ledger, in order.
func readLedger(t *testing.T, r audit.Result) []string {
	t.Helper()

	var ops []string

	for _, raw := range jsonLines(t, ledgerPath(r)) {
		var l ledgerLine
		if err := json.Unmarshal(raw, &l); err != nil {
			t.Errorf("the ledger holds a line that is not JSON: %v", err)

			continue
		}

		ops = append(ops, l.Op)
	}

	return ops
}

// jsonLines reads a file of JSON lines.
func jsonLines(t *testing.T, path string) [][]byte {
	t.Helper()

	file, err := os.Open(path)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}

	defer func() { _ = file.Close() }()

	var out [][]byte

	scanner := bufio.NewScanner(file)
	scanner.Buffer(make([]byte, 1<<20), 1<<24)

	for scanner.Scan() {
		out = append(out, slices.Clone(scanner.Bytes()))
	}

	if err := scanner.Err(); err != nil {
		t.Fatalf("read %s: %v", path, err)
	}

	return out
}

// auditCounts reads one kind's audit line off an invocation.
func auditCounts(t *testing.T, r audit.Result, kind testgate.AuditKind) map[string]int {
	t.Helper()

	for _, l := range r.AuditLines {
		if a, ok := testgate.ParseAudit(l); ok && a.Kind == kind {
			return a.Counts
		}
	}

	t.Fatalf("no %s audit line: %v", kind, r.AuditLines)

	return nil
}

// read parses a result's report with its exit.
func read(t *testing.T, r audit.Result) identity.Identity {
	t.Helper()

	id, err := identity.Parse(r.Stdout)
	if err != nil {
		t.Fatalf("Parse() error = %v\n%s", err, r.Stdout)
	}

	return id.WithExit(r.ExitCode)
}

// count is how many resources a listing holds.
func count(l dockertest.Listing) int {
	return len(l.Containers) + len(l.Networks) + len(l.Volumes) + len(l.Images)
}

// linesStarting counts the lines of text that start with prefix.
func linesStarting(text, prefix string) int {
	n := 0

	for line := range strings.Lines(text) {
		if strings.HasPrefix(line, prefix) {
			n++
		}
	}

	return n
}

func TestDecoysSurviveEveryScenario(t *testing.T) {
	t.Parallel()

	state := keptCheck(t)

	for name, r := range map[string]audit.Result{
		"kept": state.result, cleanCommand: state.clean, "exit-3": failedCheck(t),
	} {
		decoys := auditCounts(t, r, testgate.AuditDecoys)
		recorder := auditCounts(t, r, testgate.AuditRecorder)

		t.Logf("%s: decoys planted=%d survived=%d, calls=%d foreign-touched=%d", name, decoys["planted"],
			decoys["survived"], recorder["calls"], recorder["foreign-touched"])

		if decoys["planted"] == 0 || decoys["survived"] != decoys["planted"] || recorder["calls"] == 0 ||
			recorder["foreign-touched"] != 0 {
			t.Errorf("%s: decoys %v, recorder %v: want every decoy intact over a non-empty run, nothing foreign "+
				"touched", name, decoys, recorder)
		}
	}
}

func TestKeepThenCleanRemovesTheCheck(t *testing.T) {
	t.Parallel()

	state := keptCheck(t)
	r := state.result

	if !strings.Contains(r.Stderr, "stutter clean --check "+r.CheckID) {
		t.Errorf("stderr does not name the clean of %s:\n%s", r.CheckID, r.Stderr)
	}

	for _, c := range state.containers {
		if c.State.Running || c.Config.Labels[rules.LabelCheck] != r.CheckID {
			t.Errorf("kept container %s: running=%v check=%q, want stopped and labelled %s", c.ID, c.State.Running,
				c.Config.Labels[rules.LabelCheck], r.CheckID)
		}
	}

	wouldRemove := linesStarting(state.dryRun.Stdout, "would remove ")
	removed := linesStarting(state.clean.Stdout, "removed ")

	t.Logf("kept containers=%d resources=%d; dry run would remove=%d; clean removed=%d, left=%d",
		len(state.containers), count(state.listing), wouldRemove, removed, count(state.afterClean))

	if len(state.containers) == 0 || wouldRemove == 0 || removed == 0 {
		t.Errorf("containers %d, would remove %d, removed %d: want every count above 0", len(state.containers),
			wouldRemove, removed)
	}

	if count(state.afterDry) != count(state.listing) {
		t.Errorf("clean --dry-run changed the check's resources: %d before, %d after", count(state.listing),
			count(state.afterDry))
	}

	if state.dryRun.ExitCode != 0 || state.clean.ExitCode != 0 || count(state.afterClean) != 0 {
		t.Errorf("dry run exits %d, clean exits %d leaving %d resources; want 0, 0, 0", state.dryRun.ExitCode,
			state.clean.ExitCode, count(state.afterClean))
	}

	if !strings.Contains(state.clean.Stdout, "check="+r.CheckID) {
		t.Errorf("clean does not name the check it removed:\n%s", state.clean.Stdout)
	}
}

func TestAKeptCheckIsLeftUntilClean(t *testing.T) {
	t.Parallel()

	state := keptCheck(t)
	targets := 0

	for _, c := range state.containers {
		if c.Config.Labels[rules.LabelKind] == string(rules.KindTarget) {
			targets++
		}
	}

	t.Logf("kept targets=%d networks=%d volumes=%d images=%d; ledger ops %v", targets,
		len(state.listing.Networks), len(state.listing.Volumes), len(state.listing.Images), state.ledgerOps)

	if targets == 0 || len(state.listing.Networks) == 0 || len(state.listing.Volumes) == 0 ||
		len(state.listing.Images) == 0 {
		t.Error("the kept check left no final target, network, volume or image")
	}

	if !slices.Contains(state.ledgerOps, "kept") {
		t.Errorf("the ledger never records the check as kept: %v", state.ledgerOps)
	}

	for _, id := range state.snapshots {
		if !retainedLine(state.result.Stderr, id) {
			t.Errorf("stderr names no retained snapshot image %s and what it holds", id)
		}
	}

	t.Logf("snapshot images=%d", len(state.snapshots))

	if len(state.snapshots) == 0 {
		t.Error("the kept check kept no snapshot image")
	}

	if got, want := read(t, state.result), audit.ToyIdentity(); got.Text() != want.Text() {
		t.Errorf("the kept check's verdict differs from an unkept one:\n%s\nunkept:\n%s", got.Text(), want.Text())
	}
}

// retainedLine reports whether stderr names the image as retained, with what it holds.
func retainedLine(stderr, id string) bool {
	short := strings.TrimPrefix(id, "sha256:")

	for line := range strings.Lines(stderr) {
		fields := strings.Fields(line)
		if len(fields) > 4 && fields[0] == "retained" && fields[1] == string(provision.ResourceImage) &&
			sameImage(strings.TrimPrefix(fields[2], "sha256:"), short) && strings.Contains(line, " holds ") {
			return true
		}
	}

	return false
}

// sameImage reports whether two image IDs name one image, either possibly shortened.
func sameImage(a, b string) bool {
	return a != "" && b != "" && (strings.HasPrefix(a, b) || strings.HasPrefix(b, a))
}

func TestAKeptCheckLeaksNoSecret(t *testing.T) {
	t.Parallel()

	secrets := auditCounts(t, keptCheck(t).result, testgate.AuditSecrets)

	t.Logf("secrets %v", secrets)

	if secrets["sentinel-hits"] != 0 || secrets["scanned-files"] == 0 || secrets["scanned-argv"] == 0 {
		t.Errorf("secrets %v: want no hit over a non-empty scan of files and argv", secrets)
	}
}

func TestTheCAKeyIsNeverWritten(t *testing.T) {
	t.Parallel()

	state := keptCheck(t)
	holding := 0

	for path, content := range state.files {
		if strings.Contains(content, "PRIVATE KEY") {
			holding++

			t.Errorf("%s holds a private key", path)
		}
	}

	t.Logf("files scanned=%d holding a private key=%d", len(state.files), holding)

	if len(state.files) == 0 {
		t.Error("files scanned=0")
	}
}

func TestNoValueReachesAnArgv(t *testing.T) {
	t.Parallel()

	state := keptCheck(t)
	sentinels := append(strings.Split(state.multiLine, "\n"), state.result.Sentinel)

	argvs := make([]string, 0, len(state.result.Argv)+len(state.logLines))
	for _, argv := range state.result.Argv {
		argvs = append(argvs, strings.Join(argv, " "))
	}

	for _, l := range state.logLines {
		if l.Kind == callKind {
			argvs = append(argvs, strings.Join(l.Argv, " "))
		}
	}

	found := 0

	for _, sentinel := range sentinels {
		for _, argv := range argvs {
			found += strings.Count(argv, sentinel)
		}
	}

	t.Logf("argv scanned %d, sentinels %d, found %d", len(argvs), len(sentinels), found)

	if len(argvs) == 0 || found != 0 {
		t.Errorf("argv scanned %d, found %d: want a non-empty scan and no value", len(argvs), found)
	}
}

func TestTheStoreStaysInsideTheCheck(t *testing.T) {
	t.Parallel()

	state := keptCheck(t)

	for _, name := range []provision.HostName{provision.HostStore, provision.HostB0, provision.HostB1} {
		if !state.busDirs[name] {
			t.Errorf("the kept check holds no %s", name)
		}
	}

	t.Logf("bus stores inside the private directory=%d outside=%d", len(state.storesInside),
		len(state.storesOutside))

	if len(state.storesInside) == 0 || len(state.storesOutside) != 0 {
		t.Errorf("bus stores inside %v, outside %v: want some inside and none outside", state.storesInside,
			state.storesOutside)
	}
}

func TestEveryFillLeavesOneHoldLine(t *testing.T) {
	t.Parallel()

	state := keptCheck(t)
	holds := 0

	for _, l := range state.logLines {
		if l.Kind == "hold" {
			holds++
		}
	}

	runs, err := identity.RunLines(state.result.Stderr)
	if err != nil {
		t.Fatal(err)
	}

	filled := 0

	// A run that published has a span from publication to the end of its drain; one the wire refused
	// before publishing, and the probe start and discovery, have none.
	for _, r := range runs {
		if r.Span > 0 {
			filled++
		}
	}

	t.Logf("hold lines=%d runs with a fill=%d", holds, filled)

	if holds == 0 || holds != filled {
		t.Errorf("hold lines %d, runs with a fill %d: want one hold per fill", holds, filled)
	}
}

func TestTheComposePathUsesEveryDriverMethod(t *testing.T) {
	t.Parallel()

	state := keptCheck(t)
	verbs := map[string]int{}
	lastStart := 0

	for i, l := range state.logLines {
		if l.Kind == callKind && l.Verb == "start" {
			lastStart = i
		}
	}

	// Close is the teardown's listing of what the check left: the list calls after the last start.
	for i, l := range state.logLines {
		switch {
		case l.Kind != callKind:
		case i > lastStart && strings.HasSuffix(l.Verb, "List"):
			verbs["close:"+l.Verb]++
		default:
			verbs[l.Verb]++
		}
	}

	methods := []struct {
		name  string
		verbs []string
	}{
		{"Open", []string{"context", "version", "info"}},
		{"ResolveImage", []string{"imageInspect", "pull"}},
		{"Build", []string{"composeBuild"}},
		{"Import", []string{"import"}},
		{"CreateNetwork", []string{"networkCreate"}},
		{"CreateContainer", []string{"create"}},
		{"Stop", []string{"kill", "stopGraceful"}},
		{"Remove", []string{"remove", "networkRemove", "volumeRemove", "imageRemove"}},
		{"Close", []string{"close:containerList", "close:networkList", "close:volumeList", "close:imageList"}},
	}

	for _, m := range methods {
		n := 0
		for _, verb := range m.verbs {
			n += verbs[verb]
		}

		t.Logf("%s calls=%d", m.name, n)

		if n == 0 {
			t.Errorf("the kept check never called %s", m.name)
		}
	}
}

func TestAFailedCheckKeepsOnlyItsLogs(t *testing.T) {
	t.Parallel()

	r := failedCheck(t)
	if r.ExitCode != report.ExitSetupError {
		t.Errorf("exit %d, want 3\n%s", r.ExitCode, r.Stdout)
	}

	// A whole-check setup failure ends the report: it must be the target's own exit, not a failure the
	// exit set off.
	stdout := strings.Split(strings.TrimSpace(r.Stdout), "\n")
	last := stdout[len(stdout)-1]
	t.Logf("the report ends: %q", last)

	if !regexp.MustCompile(`\b` + targetExit + `\b`).MatchString(last) {
		t.Errorf("the report's setup failure never names the target's exit code %s: %q", targetExit, last)
	}

	logs := 0

	for path := range readTree(t, r.PrivateDir) {
		switch {
		case strings.HasPrefix(path, filepath.Join(r.PrivateDir, "logs")+string(os.PathSeparator)):
			logs++
		case path == filepath.Join(r.PrivateDir, invocationLog):
		default:
			t.Errorf("the failed check kept %s beside its logs", path)
		}
	}

	t.Logf("kept logs=%d", logs)

	if logs == 0 {
		t.Error("the failed check kept no log")
	}

	if info, err := os.Stat(r.PrivateDir); err != nil || info.Mode().Perm() != 0o700 {
		t.Errorf("the private directory %s: %v, want mode 0700", r.PrivateDir, err)
	}

	for line := range strings.Lines(r.Stderr) {
		if path, ok := strings.CutPrefix(strings.TrimSpace(line), "stutter: log "); ok {
			if _, err := os.Stat(path); err != nil {
				t.Errorf("a printed log path does not exist: %v", err)
			}
		}
	}

	if left := r.Docker.Listing(t, rules.LabelCheck+"="+r.CheckID); count(left) != 0 {
		t.Errorf("the failed check left %d resources", count(left))
	}

	cleaned := audit.Run(t, audit.Invocation{
		Args: []string{cleanCommand}, StateDir: r.StateDir, Adopt: []string{r.CheckID}, Expect: audit.NoMutation,
	})

	for _, path := range []string{r.PrivateDir, ledgerPath(r)} {
		if _, err := os.Stat(path); cleaned.ExitCode != 0 || err == nil {
			t.Errorf("clean exits %d and leaves %s", cleaned.ExitCode, path)
		}
	}
}

func TestADotEnvProjectNameCreatesNoForeignTag(t *testing.T) {
	t.Parallel()

	project := audit.Fixture(t)
	project.Write(t, ".env", "COMPOSE_PROJECT_NAME=someoneelse\n")

	r := audit.Run(t, audit.Invocation{
		Project: &project, Expect: audit.Provisions, Args: project.Args("check", nil, consumerFlag, plantedName),
	})

	if tags := auditCounts(t, r, testgate.AuditTags); tags["moved"] != 0 {
		t.Errorf("tags moved: %v", tags)
	}

	for ref := range r.Docker.ImageTags(t) {
		if strings.Contains(ref, "someoneelse") {
			t.Errorf("the check tagged %s under the .env's project name", ref)
		}
	}

	var row string

	for _, lines := range read(t, r).Rows {
		if text := strings.Join(lines, "\n"); strings.Contains(text, filepath.Base(project.Compose)) {
			row = text
		}
	}

	t.Logf("compose row: %q", row)

	if !strings.Contains(row, ".env") || strings.Contains(row, "no .env") {
		t.Errorf("the compose row does not say a .env was read: %q", row)
	}
}

package toycheck_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/Wintersta7e/stutter/internal/acceptance/audit"
	"github.com/Wintersta7e/stutter/internal/acceptance/identity"
	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/harness"
	"github.com/Wintersta7e/stutter/internal/provision"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
)

var (
	// toyRun is the one audited check of the toy project every test here reads.
	toyRun audit.Once
	// shared is what the shared run read of the engine and the project around the check.
	shared toyState
	// stateDir outlives every test, so a later clean reads the state the shared check left.
	stateDir string
)

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "toycheck-state")
	if err != nil {
		panic(err)
	}

	stateDir = dir

	defer func() { _ = os.RemoveAll(dir) }()

	dockertest.Main(m)
}

// Engine inspect shapes the tests read, under the engine's own field names.
type (
	portBinding struct {
		HostIP   string `json:"HostIp"`   //nolint:tagliatelle // the engine's own field name.
		HostPort string `json:"HostPort"` //nolint:tagliatelle // the engine's own field name.
	}
	bindOptions struct {
		ReadOnlyForceRecursive bool `json:"ReadOnlyForceRecursive"` //nolint:tagliatelle // the engine's own field name.
	}
	hostMount struct {
		BindOptions *bindOptions `json:"BindOptions"` //nolint:tagliatelle // the engine's own field name.
		Type        string       `json:"Type"`        //nolint:tagliatelle // the engine's own field name.
		Source      string       `json:"Source"`      //nolint:tagliatelle // the engine's own field name.
		Target      string       `json:"Target"`      //nolint:tagliatelle // the engine's own field name.
		ReadOnly    bool         `json:"ReadOnly"`    //nolint:tagliatelle // the engine's own field name.
	}
	mountPoint struct {
		Type        string `json:"Type"`        //nolint:tagliatelle // the engine's own field name.
		Name        string `json:"Name"`        //nolint:tagliatelle // the engine's own field name.
		Source      string `json:"Source"`      //nolint:tagliatelle // the engine's own field name.
		Destination string `json:"Destination"` //nolint:tagliatelle // the engine's own field name.
		RW          bool   `json:"RW"`          //nolint:tagliatelle // the engine's own field name.
	}
	ipamConfig struct {
		IPv4Address string `json:"IPv4Address"` //nolint:tagliatelle // the engine's own field name.
	}
	endpoint struct {
		IPAMConfig *ipamConfig `json:"IPAMConfig"` //nolint:tagliatelle // the engine's own field name.
		IPAddress  string      `json:"IPAddress"`  //nolint:tagliatelle // the engine's own field name.
		NetworkID  string      `json:"NetworkID"`  //nolint:tagliatelle // the engine's own field name.
		Aliases    []string    `json:"Aliases"`    //nolint:tagliatelle // the engine's own field name.
	}
	containerConfig struct {
		Labels   map[string]string `json:"Labels"`   //nolint:tagliatelle // the engine's own field name.
		Hostname string            `json:"Hostname"` //nolint:tagliatelle // the engine's own field name.
		Image    string            `json:"Image"`    //nolint:tagliatelle // the engine's own field name.
		Env      []string          `json:"Env"`      //nolint:tagliatelle // the engine's own field name.
	}
	hostConfig struct {
		PortBindings map[string][]portBinding `json:"PortBindings"` //nolint:tagliatelle // the engine's own field name.
		DNS          []string                 `json:"Dns"`          //nolint:tagliatelle // the engine's own field name.
		Mounts       []hostMount              `json:"Mounts"`       //nolint:tagliatelle // the engine's own field name.
	}
	networkSettings struct {
		Networks map[string]endpoint      `json:"Networks"` //nolint:tagliatelle // the engine's own field name.
		Ports    map[string][]portBinding `json:"Ports"`    //nolint:tagliatelle // the engine's own field name.
	}
	containerInspect struct {
		Config          containerConfig `json:"Config"`          //nolint:tagliatelle // the engine's own field name.
		NetworkSettings networkSettings `json:"NetworkSettings"` //nolint:tagliatelle // the engine's own field name.
		HostConfig      hostConfig      `json:"HostConfig"`      //nolint:tagliatelle // the engine's own field name.
		ID              string          `json:"Id"`              //nolint:tagliatelle // the engine's own field name.
		Image           string          `json:"Image"`           //nolint:tagliatelle // the engine's own field name.
		Name            string          `json:"Name"`            //nolint:tagliatelle // the engine's own field name.
		Mounts          []mountPoint    `json:"Mounts"`          //nolint:tagliatelle // the engine's own field name.
		RestartCount    int             `json:"RestartCount"`    //nolint:tagliatelle // the engine's own field name.
	}
	ipamSubnet struct {
		Subnet string `json:"Subnet"` //nolint:tagliatelle // the engine's own field name.
	}
	ipam struct {
		Config []ipamSubnet `json:"Config"` //nolint:tagliatelle // the engine's own field name.
	}
	member struct {
		Name        string `json:"Name"`        //nolint:tagliatelle // the engine's own field name.
		IPv4Address string `json:"IPv4Address"` //nolint:tagliatelle // the engine's own field name.
	}
	networkInspect struct {
		Containers map[string]member `json:"Containers"` //nolint:tagliatelle // the engine's own field name.
		Labels     map[string]string `json:"Labels"`     //nolint:tagliatelle // the engine's own field name.
		ID         string            `json:"Id"`         //nolint:tagliatelle // the engine's own field name.
		Name       string            `json:"Name"`       //nolint:tagliatelle // the engine's own field name.
		IPAM       ipam              `json:"IPAM"`       //nolint:tagliatelle // the engine's own field name.
		Internal   bool              `json:"Internal"`   //nolint:tagliatelle // the engine's own field name.
		EnableIPv6 bool              `json:"EnableIPv6"` //nolint:tagliatelle // the engine's own field name.
	}
)

// kind is a container's Stutter kind.
func (c containerInspect) kind() string {
	return c.Config.Labels[rules.LabelKind]
}

// targetStart is one target container and its networks, read just before the engine started it.
type targetStart struct {
	networks  map[string]networkInspect
	container containerInspect
}

// toyState is what the shared run read of the engine and the project around the check.
//
// Field order is dictated by govet's fieldalignment check, not by reading order.
type toyState struct {
	project      audit.Project
	corpusBefore string
	corpusAfter  string
	sharedBefore []string
	sharedAfter  []string
	targetStarts []targetStart
	result       audit.Result
	// anonymous and anonymousGone count the create-time anonymous volumes, and those the engine no
	// longer holds once the check ended.
	anonymous     int
	anonymousGone int
	mu            sync.Mutex
}

// sharedToy runs the toy check once for the package — exactly the four names on the command line,
// the user's own stack planted around it — and returns what it did.
func sharedToy(t *testing.T) *toyState {
	t.Helper()

	toyRun.Do(t, func(t *testing.T) audit.Result {
		t.Helper()

		project := audit.Fixture(t)
		docker := dockertest.Require(t).Docker(t)

		shared.project = project
		shared.corpusBefore, shared.sharedBefore = treeHash(t, project.Messages), listing(t, project.Dir, "shared")

		result := audit.Run(t, audit.Invocation{
			Project:   &project,
			Dir:       project.Dir,
			StateDir:  stateDir,
			PlantFull: true,
			Expect:    audit.Provisions,
			Args: []string{
				"check",
				"--compose",
				"compose.yaml",
				"--service",
				"app",
				"--stream",
				"ORDERS",
				"--corpus",
				"messages",
			},
			BeforeStart: func(id string) { shared.readStart(t, docker, id) },
		})

		shared.result = result
		shared.corpusAfter, shared.sharedAfter = treeHash(t, project.Messages), listing(t, project.Dir, "shared")
		shared.anonymous, shared.anonymousGone = anonymousVolumes(t, docker, result)

		return result
	})

	return &shared
}

// readStart records a target container and its networks as they are just before its start.
func (s *toyState) readStart(t *testing.T, docker *dockertest.Docker, id string) {
	t.Helper()

	raw := docker.Inspect(t, dockertest.ObjectContainer, id)
	if raw == nil {
		return
	}

	var c containerInspect
	if err := json.Unmarshal(raw, &c); err != nil || c.kind() != string(rules.KindTarget) {
		return
	}

	start := targetStart{container: c, networks: map[string]networkInspect{}}

	for name := range c.NetworkSettings.Networks {
		var n networkInspect
		if netRaw := docker.Inspect(
			t,
			dockertest.ObjectNetwork,
			name,
		); netRaw != nil &&
			json.Unmarshal(netRaw, &n) == nil {
			start.networks[name] = n
		}
	}

	s.mu.Lock()
	s.targetStarts = append(s.targetStarts, start)
	s.mu.Unlock()
}

// anonymousVolumes counts the volumes containers got at create that no call created, and how many
// of them the engine no longer holds.
//
//nolint:nonamedreturns // two counts of one type: the names say which is which.
func anonymousVolumes(t *testing.T, docker *dockertest.Docker, r audit.Result) (anonymous, gone int) {
	t.Helper()

	created := r.Recorder.Created()

	for _, in := range r.Recorder.InspectsOf("", dockertest.PhaseCreate) {
		for _, m := range in.Mounts {
			if m.Type != "volume" || slices.Contains(explicitVolumes(r), m.Name) ||
				!slices.Contains(created.Volumes, m.Name) {
				continue
			}

			anonymous++

			if docker.Inspect(t, dockertest.ObjectVolume, m.Name) == nil {
				gone++
			}
		}
	}

	return anonymous, gone
}

// explicitVolumes are the volumes a volume-create call made.
func explicitVolumes(r audit.Result) []string {
	var out []string

	for _, c := range r.Recorder.Calls() {
		if c.Method == http.MethodPost && strings.HasSuffix(c.Path, "/volumes/create") && c.Created != "" {
			out = append(out, c.Created)
		}
	}

	return out
}

// treeHash hashes every file's name, size and content under dir.
func treeHash(t *testing.T, dir string) string {
	t.Helper()

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = root.Close() }()

	sum := sha256.New()

	err = fs.WalkDir(root.FS(), ".", func(rel string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}

		content, readErr := root.ReadFile(rel)
		if readErr != nil {
			return readErr
		}

		_, _ = sum.Write([]byte(rel + "\x00" + strconv.Itoa(len(content)) + "\x00"))
		_, _ = sum.Write(content)

		return nil
	})
	if err != nil {
		t.Fatalf("hash %s: %v", dir, err)
	}

	return hex.EncodeToString(sum.Sum(nil))
}

// listing is the entries of dir/sub.
func listing(t *testing.T, dir, sub string) []string {
	t.Helper()

	entries, err := os.ReadDir(filepath.Join(dir, sub))
	if err != nil {
		t.Fatal(err)
	}

	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}

	return names
}

// parsed is the shared run's report, read through the one parser.
func parsed(t *testing.T) identity.Identity {
	t.Helper()

	id, err := identity.Parse(sharedToy(t).result.Stdout)
	if err != nil {
		t.Fatalf("Parse() error = %v", err)
	}

	return id
}

// inspectsOf decodes the recorder's create-time read-backs of containers of kind.
func inspectsOf(t *testing.T, kind rules.Kind) []containerInspect {
	t.Helper()

	inspects := sharedToy(t).result.Recorder.InspectsOf(string(kind), dockertest.PhaseCreate)
	out := make([]containerInspect, 0, len(inspects))

	for _, in := range inspects {
		var c containerInspect
		if err := json.Unmarshal(in.Raw, &c); err != nil {
			t.Fatalf("decode the read-back of %s: %v", in.ID, err)
		}

		out = append(out, c)
	}

	return out
}

// Consumer names, as the toy declares them.
const (
	headerguard = "headerguard"
	httpguard   = "httpguard"
	idempotent  = "idempotent"
	kvguard     = "kvguard"
	planted     = "planted"
	uncovered   = "uncovered"
)

// checkedConsumers are the consumers the corpus reaches.
func checkedConsumers() []string {
	return []string{headerguard, httpguard, idempotent, kvguard, planted}
}

// hostMode is the host-address mode the check must use on this engine: Docker Desktop reaches the
// host by its alias, a native engine by the gateway. The engine kind is read the way the product
// reads it, independently of the report under test.
func hostMode(t *testing.T) string {
	t.Helper()

	engine, err := provision.Preconditions(t.Context())
	if err != nil {
		t.Fatalf("read the engine: %v", err)
	}

	t.Logf("engine platform %q", engine.Platform)

	if strings.Contains(engine.Platform, "Docker Desktop") {
		return harness.ModeHostAlias.String()
	}

	return harness.ModeGateway.String()
}

package audit

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/Wintersta7e/stutter/internal/dockertest"
	"github.com/Wintersta7e/stutter/internal/provision/rules"
)

// The decoys' image, and what the user's own database decoy is reached with.
const (
	decoyImage     = "postgres:18-alpine"
	decoyUser      = "decoy"
	decoyPort      = 5432
	decoyReadyWait = 60 * time.Second
	decoyPoll      = 250 * time.Millisecond
	composeProject = "com.docker.compose.project"
	composeService = "com.docker.compose.service"
	checkIDBytes   = 16
	// SharedDecoy is the sentinel file PlantFull writes into the project's bind directory.
	SharedDecoy = "decoy-sentinel.txt"
	// exitAtOnce is a decoy container's command: it has nothing to run.
	exitAtOnce = "true"
)

// planted is one decoy and what it looked like when planted.
type planted struct {
	fingerprint string
	what        dockertest.Object
	id          string
}

// Decoys are resources a user or another check owns, planted before an invocation; every one must
// survive it unchanged.
//
// Field order is dictated by govet's fieldalignment check, not by reading order.
type Decoys struct {
	docker *dockertest.Docker
	// tags maps each planted image reference to its image ID.
	tags map[string]string
	// sharedFile and sharedContent are the sentinel planted in the project's bind directory.
	sharedFile, sharedContent string
	// rowDSN reaches the user's own database directly; rowSentinel is the row it holds.
	rowDSN, rowSentinel string
	items               []planted
}

// PlantMinimal plants the decoys every invocation gets: an unlabelled container named the way a user
// names theirs after Stutter, and a container carrying another check's labels.
func PlantMinimal(t *testing.T) *Decoys {
	t.Helper()

	docker := dockertest.Require(t).Docker(t)
	d := &Decoys{docker: docker, tags: map[string]string{}}

	d.remember(t, dockertest.ObjectContainer, docker.Create(t, dockertest.CreateSpec{
		Image: decoyImage, Name: "stutter-" + randomHex(checkIDBytes), Unlabelled: true, Cmd: []string{exitAtOnce},
	}))
	d.remember(t, dockertest.ObjectContainer, docker.Create(t, dockertest.CreateSpec{
		Image: decoyImage, Cmd: []string{exitAtOnce},
		Labels: map[string]string{rules.LabelCheck: randomHex(checkIDBytes), rules.LabelKind: "target"},
	}))

	return d
}

// PlantFull plants PlantMinimal's decoys and AUDIT-3's: the user's own stack of the project in
// projectDir — its default network, a data volume holding a sentinel, and its database holding a
// sentinel row, all carrying compose's labels — a sentinel in the project's bind directory, images
// under the project's own names, an exited container of a foreign compose project, and a volume
// carrying another check's label.
func PlantFull(t *testing.T, projectDir string) *Decoys {
	t.Helper()

	d := PlantMinimal(t)
	project := filepath.Base(projectDir)

	d.plantStack(t, project)
	d.plantShared(t, projectDir)

	for _, service := range []string{"app", "line"} {
		ref := project + "-" + service + ":latest"
		id := d.docker.Import(t, emptyLayer(t), ref, nil)
		d.tags[ref] = id
		d.remember(t, dockertest.ObjectImage, id)
	}

	foreign := d.docker.Create(t, dockertest.CreateSpec{
		Image: decoyImage, Cmd: []string{exitAtOnce},
		Labels: map[string]string{composeProject: "elsewhere" + randomHex(projectBytes), composeService: "worker"},
	})
	d.docker.Start(t, foreign)
	d.docker.Wait(t, foreign)
	d.remember(t, dockertest.ObjectContainer, foreign)

	volume := d.docker.CreateVolume(t, "", map[string]string{rules.LabelCheck: randomHex(checkIDBytes)})
	d.remember(t, dockertest.ObjectVolume, volume)

	return d
}

// Verify re-reads every decoy and returns how many were planted and how many survived unchanged.
//
//nolint:nonamedreturns // two counts of one type: the names say which is which.
func (d *Decoys) Verify(t *testing.T) (plantedCount, survived int) {
	t.Helper()

	tags := d.docker.ImageTags(t)

	for _, item := range d.items {
		if fingerprint(t, d.docker, item.what, item.id) == item.fingerprint && item.fingerprint != "" {
			survived++
		} else {
			t.Logf("decoy %s %s changed or is gone", item.what, item.id)
		}
	}

	plantedCount = len(d.items)

	for ref, id := range d.tags {
		plantedCount++

		if tags[ref] == id {
			survived++
		} else {
			t.Logf("decoy tag %s moved", ref)
		}
	}

	if d.sharedFile != "" {
		plantedCount++

		if content, err := os.ReadFile(d.sharedFile); err == nil && string(content) == d.sharedContent {
			survived++
		}
	}

	if d.rowDSN != "" {
		plantedCount++

		if readSentinelRow(t, d.rowDSN) == d.rowSentinel {
			survived++
		}
	}

	return plantedCount, survived
}

// plantStack plants the user's own compose stack of project, the way compose itself would have.
func (d *Decoys) plantStack(t *testing.T, project string) {
	t.Helper()

	labels := func(extra map[string]string) map[string]string {
		out := map[string]string{composeProject: project}
		maps.Copy(out, extra)

		return out
	}

	network := d.docker.CreateNetwork(t, project+"_default", netip.Prefix{},
		labels(map[string]string{"com.docker.compose.network": "default"}))
	d.remember(t, dockertest.ObjectNetwork, network)

	volume := d.docker.CreateVolume(t, project+"_data", labels(map[string]string{"com.docker.compose.volume": "data"}))

	d.rowSentinel = "row-" + randomHex(checkIDBytes)
	password := "pw" + randomHex(projectBytes)

	// The database runs on the engine's default network: the test network above holds its subnet
	// without a host address, so a port published from it would not answer the test.
	db := d.docker.Create(t, dockertest.CreateSpec{
		Image: decoyImage, Name: project + "-db-1",
		Env:     map[string]string{"POSTGRES_USER": decoyUser, "POSTGRES_PASSWORD": password, "POSTGRES_DB": decoyUser},
		Labels:  labels(map[string]string{composeService: "db"}),
		Mounts:  []string{"type=volume,source=" + volume + ",target=/var/lib/postgresql"},
		Publish: []uint16{decoyPort},
	})
	d.docker.CopyIn(t, db, "/var/lib/postgresql", sentinelArchive(t, "decoy-sentinel", d.rowSentinel))
	d.docker.Start(t, db)

	addr := d.docker.Port(t, db, decoyPort)
	d.rowDSN = fmt.Sprintf("postgres://%s:%s@%s/%s?sslmode=disable", decoyUser, password, addr, decoyUser)

	writeSentinelRow(t, d.rowDSN, d.rowSentinel)
	d.remember(t, dockertest.ObjectVolume, volume)
	d.remember(t, dockertest.ObjectContainer, db)
}

// plantShared writes a sentinel into the project's bind directory.
func (d *Decoys) plantShared(t *testing.T, projectDir string) {
	t.Helper()

	d.sharedFile = filepath.Join(projectDir, "shared", SharedDecoy)
	d.sharedContent = "decoy " + randomHex(checkIDBytes) + "\n"

	if err := os.WriteFile(d.sharedFile, []byte(d.sharedContent), fileMode); err != nil {
		t.Fatalf("plant the bind-directory sentinel: %v", err)
	}
}

// remember records a decoy as it is now.
func (d *Decoys) remember(t *testing.T, what dockertest.Object, id string) {
	t.Helper()

	d.items = append(d.items, planted{what: what, id: id, fingerprint: fingerprint(t, d.docker, what, id)})
}

// inspectedConfig and inspectedState are the parts of a container or image inspect a fingerprint
// reads.
type (
	inspectedConfig struct {
		Labels map[string]string `json:"Labels"` //nolint:tagliatelle // the engine's own field name
	}
	inspectedState struct {
		Status string `json:"Status"` //nolint:tagliatelle // the engine's own field name
		Pid    int    `json:"Pid"`    //nolint:tagliatelle // the engine's own field name
	}
)

// inspected is the part of an inspect a decoy's fingerprint reads.
type inspected struct {
	Config *inspectedConfig  `json:"Config"` //nolint:tagliatelle // the engine's own field name
	State  *inspectedState   `json:"State"`  //nolint:tagliatelle // the engine's own field name
	Labels map[string]string `json:"Labels"` //nolint:tagliatelle // the engine's own field name
	ID     string            `json:"Id"`     //nolint:tagliatelle // the engine's own field name
	Name   string            `json:"Name"`   //nolint:tagliatelle // the engine's own field name
}

// fingerprint is an object's identity, labels and running process, compared as text: a stop or a
// restart changes the process. Empty when the engine no longer holds it.
func fingerprint(t *testing.T, docker *dockertest.Docker, what dockertest.Object, id string) string {
	t.Helper()

	raw := docker.Inspect(t, what, id)
	if raw == nil {
		return ""
	}

	var read inspected
	if err := json.Unmarshal(raw, &read); err != nil {
		t.Fatalf("decode the inspect of %s %s: %v", what, id, err)
	}

	labels := read.Labels
	if read.Config != nil {
		labels = read.Config.Labels
	}

	parts := []string{read.ID, read.Name}
	for _, key := range slices.Sorted(maps.Keys(labels)) {
		parts = append(parts, key+"="+labels[key])
	}

	if read.State != nil {
		parts = append(parts, "status="+read.State.Status, "pid="+strconv.Itoa(read.State.Pid))
	}

	return strings.Join(parts, "\n")
}

// emptyLayer is an image layer holding one small file.
func emptyLayer(t *testing.T) *bytes.Buffer {
	t.Helper()

	return sentinelArchive(t, "decoy", "decoy image\n")
}

// sentinelArchive is a tar holding one file.
func sentinelArchive(t *testing.T, name, content string) *bytes.Buffer {
	t.Helper()

	var archive bytes.Buffer

	w := tar.NewWriter(&archive)
	if err := w.WriteHeader(&tar.Header{Name: name, Mode: fileMode, Size: int64(len(content))}); err != nil {
		t.Fatal(err)
	}

	if _, err := w.Write([]byte(content)); err != nil {
		t.Fatal(err)
	}

	if err := w.Close(); err != nil {
		t.Fatal(err)
	}

	return &archive
}

// writeSentinelRow waits for the database at dsn to accept a connection and writes the sentinel row.
func writeSentinelRow(t *testing.T, dsn, sentinel string) {
	t.Helper()

	conn := connectWhenReady(t, dsn)
	defer func() { _ = conn.Close(context.WithoutCancel(t.Context())) }()

	for _, statement := range []string{`CREATE TABLE decoy (v TEXT NOT NULL)`, `INSERT INTO decoy (v) VALUES ($1)`} {
		var args []any
		if strings.Contains(statement, "$1") {
			args = []any{sentinel}
		}

		if _, err := conn.Exec(t.Context(), statement, args...); err != nil {
			t.Fatalf("write the sentinel row: %v", err)
		}
	}
}

// readSentinelRow reads the sentinel row back, or returns empty.
func readSentinelRow(t *testing.T, dsn string) string {
	t.Helper()

	conn, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Logf("reach the decoy database: %v", err)

		return ""
	}

	defer func() { _ = conn.Close(context.WithoutCancel(t.Context())) }()

	var v string
	if err := conn.QueryRow(t.Context(), `SELECT v FROM decoy`).Scan(&v); err != nil {
		t.Logf("read the sentinel row: %v", err)

		return ""
	}

	return v
}

// connectWhenReady connects to dsn, retrying while the database starts.
func connectWhenReady(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()

	deadline := time.Now().Add(decoyReadyWait)

	for {
		conn, err := pgx.Connect(t.Context(), dsn)
		if err == nil {
			return conn
		}

		if time.Now().After(deadline) {
			t.Fatalf("the decoy database never accepted a connection: %v", err)
		}

		time.Sleep(decoyPoll)
	}
}

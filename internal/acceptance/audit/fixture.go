// Package audit runs the stutter binary the way a user would, against the toy compose project, and
// audits everything it did to the engine: every call through a recorder, every docker process
// through a shim first on PATH, the tags that existed before it, what it left behind, the decoys it
// must not touch, and every byte it wrote for a secret. Every binary-level Docker test goes through
// Run; the counter fails a suite with no audited invocation.
package audit

import (
	"archive/tar"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/dockertest"
)

// The packages the audit builds, relative to the module root.
const (
	stutterPkg = "./cmd/stutter"
	toysvcPkg  = "./internal/toyservice/toysvc"
	projectRel = "internal/toyservice/project"
	binaryName = "toysvc"
	binaryMode = 0o755
	// projectBytes and tagBytes size the random parts of the copy's name and the line image's tag.
	projectBytes = 4
	tagBytes     = 8
	dirMode      = 0o750
	fileMode     = 0o600
)

// errNoModule means no go.mod was found above the test's working directory.
var errNoModule = errors.New("no go.mod above the working directory")

// Project is a copy of the toy compose project in a test's temp directory, ready to run.
type Project struct {
	// Dir is the copy; its base name is the compose project's name.
	Dir string
	// Compose and Messages are the compose file and the corpus directory in the copy.
	Compose  string
	Messages string
	// LineImage is the line dependency's image, imported for this test.
	LineImage string
}

// Overlay is the path of one of the project's variant overlays in the copy.
func (p Project) Overlay(name string) string {
	return filepath.Join(p.Dir, "variants", name+".yaml")
}

// Args is a command against the toy with exactly its four names, every overlay as a further --compose
// after the project's own file, then extra.
func (p Project) Args(command string, overlays []string, extra ...string) []string {
	args := []string{command, "--compose", p.Compose}
	for _, overlay := range overlays {
		args = append(args, "--compose", overlay)
	}

	args = append(args, "--service", "app", "--stream", "ORDERS", "--corpus", p.Messages)

	return append(args, extra...)
}

// Write writes a file into the copy and returns its path.
func (p Project) Write(t *testing.T, name, content string) string {
	t.Helper()

	path := filepath.Join(p.Dir, name)
	if err := os.MkdirAll(filepath.Dir(path), dirMode); err != nil {
		t.Fatal(err)
	}

	if err := os.WriteFile(path, []byte(content), fileMode); err != nil {
		t.Fatal(err)
	}

	return path
}

// Knobs writes an overlay setting environment variables on one service and returns its path.
func (p Project) Knobs(t *testing.T, service string, env map[string]string) string {
	t.Helper()

	var overlay strings.Builder

	overlay.WriteString("services:\n  " + service + ":\n    environment:\n")

	for _, key := range slices.Sorted(maps.Keys(env)) {
		overlay.WriteString("      " + key + ": " + strconv.Quote(env[key]) + "\n")
	}

	return p.Write(t, "variants/knobs-"+service+"-"+randomHex(projectBytes)+".yaml", overlay.String())
}

// Fixture copies the toy compose project's files into the test's temp directory, drops the static
// toysvc binary into the copy for the project's build, and imports the line dependency's image: a
// service with a build of its own would be classified as a sibling and never started.
func Fixture(t *testing.T) Project {
	t.Helper()

	engine := dockertest.Require(t)
	binary := engine.Binary(t, toysvcPkg)

	root, err := moduleRoot()
	if err != nil {
		t.Fatal(err)
	}

	dir := filepath.Join(t.TempDir(), "toy"+randomHex(projectBytes))
	if err = copyTree(filepath.Join(root, projectRel), dir); err != nil {
		t.Fatalf("copy the toy project: %v", err)
	}

	content, err := os.ReadFile(binary)
	if err != nil {
		t.Fatalf("read the toy binary: %v", err)
	}

	// The project's build copies the binary into its image, which runs it: it must be executable.
	target := filepath.Join(dir, binaryName)
	if err = os.WriteFile(target, content, binaryMode); err != nil { //nolint:gosec // the copy's own path.
		t.Fatalf("drop the toy binary into the copy: %v", err)
	}

	layer, err := binaryLayer(content)
	if err != nil {
		t.Fatal(err)
	}

	ref := "toy.invalid/line:" + randomHex(tagBytes)
	engine.Docker(t).Import(t, layer, ref, []string{
		"VOLUME /var/lib/line", "ENV LINE_DATA=/var/lib/line", `ENTRYPOINT ["/toysvc"]`, `CMD ["line"]`,
	})

	return Project{
		Dir: dir, Compose: filepath.Join(dir, "compose.yaml"), Messages: filepath.Join(dir, "messages"),
		LineImage: ref,
	}
}

// binaryLayer is a one-file image layer holding the toy binary at its root.
func binaryLayer(content []byte) (*bytes.Buffer, error) {
	var layer bytes.Buffer

	w := tar.NewWriter(&layer)
	if err := w.WriteHeader(&tar.Header{Name: binaryName, Mode: binaryMode, Size: int64(len(content))}); err != nil {
		return nil, fmt.Errorf("write the layer header: %w", err)
	}

	if _, err := w.Write(content); err != nil {
		return nil, fmt.Errorf("write the layer: %w", err)
	}

	if err := w.Close(); err != nil {
		return nil, fmt.Errorf("close the layer: %w", err)
	}

	return &layer, nil
}

// copyTree copies every file under src but Go sources into dst.
func copyTree(src, dst string) error {
	from, err := os.OpenRoot(src)
	if err != nil {
		return fmt.Errorf("open %s: %w", src, err)
	}

	defer func() { _ = from.Close() }()

	if err = os.MkdirAll(dst, dirMode); err != nil {
		return fmt.Errorf("make %s: %w", dst, err)
	}

	to, err := os.OpenRoot(dst)
	if err != nil {
		return fmt.Errorf("open %s: %w", dst, err)
	}

	defer func() { _ = to.Close() }()

	err = fs.WalkDir(from.FS(), ".", func(rel string, entry fs.DirEntry, err error) error {
		switch {
		case err != nil:
			return err
		case strings.HasSuffix(rel, ".go"):
			return nil
		case entry.IsDir():
			return to.MkdirAll(rel, dirMode)
		default:
			content, readErr := from.ReadFile(rel)
			if readErr != nil {
				return fmt.Errorf("read %s: %w", rel, readErr)
			}

			return to.WriteFile(rel, content, fileMode)
		}
	})
	if err != nil {
		return fmt.Errorf("copy %s: %w", src, err)
	}

	return nil
}

// moduleRoot walks up from the working directory to the one holding go.mod.
func moduleRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("read the working directory: %w", err)
	}

	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}

		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errNoModule
		}

		dir = parent
	}
}

// randomHex returns n random bytes as hex.
func randomHex(n int) string {
	raw := make([]byte, n)
	_, _ = rand.Read(raw) // crypto/rand.Read never returns an error.

	return hex.EncodeToString(raw)
}

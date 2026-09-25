package project_test

import (
	"bytes"
	"go/parser"
	"go/token"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/Wintersta7e/stutter/internal/corpus"
	"github.com/Wintersta7e/stutter/internal/toyservice"
)

// module is the module path every module-local import begins with.
const module = "github.com/Wintersta7e/stutter/"

// The scan's rules, named in every violation.
const (
	ruleHost     = "a host that is neither an IP literal nor under .test"
	ruleLocal    = "a local path"
	ruleDotEnv   = "a .env file"
	ruleCorpus   = "a corpus file that is not text"
	ruleImage    = "an image outside the allowlist"
	projectDir   = "."
	messagesDir  = "messages"
	pythonClient = "python:3.13-alpine@sha256:79e7a9b9ff1cbceff819f856fb374477792a5967759d94df266de7b7b4120e6f"
	nodeClient   = "node:22-alpine@sha256:0a7108bf6c7bf5de370ffb1a3ed6be93d405b43ff159f681a8d18c0e2bc2e402"
	lineImage    = "${TOY_LINE_IMAGE:-toy.invalid/line:local}"
)

var (
	// schemeHost finds scheme://host; hostPort finds host:port.
	schemeHost = regexp.MustCompile(`[a-z][a-z0-9+.-]*://([^/:\s"'@]+)`)
	hostPort   = regexp.MustCompile(`(?:^|[\s"'=(\[,])([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+):[0-9]+\b`)
	localPath  = regexp.MustCompile(`/mnt/|/home/|/Users/|[A-Za-z]:\\`)
	imageLine  = regexp.MustCompile(`^\s*image:\s*(\S+)`)
)

// allowedImages are the only images the fixture may name.
func allowedImages() []string {
	return []string{"postgres:18-alpine", "nats:2.14-alpine", pythonClient, nodeClient, lineImage}
}

// violation is one rule a file breaks.
type violation struct {
	rule, file, text string
}

// scan checks every non-Go file under dir and returns how many it read and what it found.
func scan(t *testing.T, dir string) (int, []violation) {
	t.Helper()

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatalf("open %s: %v", dir, err)
	}

	defer func() { _ = root.Close() }()

	var (
		files int
		found []violation
	)

	err = fs.WalkDir(root.FS(), ".", func(rel string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() || strings.HasSuffix(rel, ".go") {
			return err
		}

		files++

		if strings.HasPrefix(entry.Name(), ".env") {
			found = append(found, violation{ruleDotEnv, rel, entry.Name()})
		}

		content, readErr := root.ReadFile(rel)
		if readErr != nil {
			return readErr
		}

		inCorpus := strings.HasPrefix(rel, messagesDir+"/")
		if inCorpus && (!utf8.Valid(content) || bytes.IndexByte(content, 0) >= 0) {
			found = append(found, violation{ruleCorpus, rel, "invalid UTF-8 or a NUL"})
		}

		found = append(found, scanText(rel, string(content))...)

		return nil
	})
	if err != nil {
		t.Fatalf("walk %s: %v", dir, err)
	}

	return files, found
}

// scanText applies the line rules to one file's text.
func scanText(rel, content string) []violation {
	var found []violation

	for line := range strings.SplitSeq(content, "\n") {
		for _, host := range hosts(line) {
			if !anonymous(host) {
				found = append(found, violation{ruleHost, rel, host})
			}
		}

		if localPath.MatchString(line) {
			found = append(found, violation{ruleLocal, rel, line})
		}

		if m := imageLine.FindStringSubmatch(line); m != nil && !slices.Contains(allowedImages(), m[1]) {
			found = append(found, violation{ruleImage, rel, m[1]})
		}
	}

	return found
}

// hosts returns every host a line names in a URL or a host:port.
func hosts(line string) []string {
	schemes := schemeHost.FindAllStringSubmatch(line, -1)
	ports := hostPort.FindAllStringSubmatch(line, -1)
	out := make([]string, 0, len(schemes)+len(ports))

	for _, m := range schemes {
		out = append(out, m[1])
	}

	for _, m := range ports {
		out = append(out, m[1])
	}

	return out
}

// anonymous reports a host that names nothing real: no dot, an IP literal, or a name under .test.
func anonymous(host string) bool {
	if !strings.Contains(host, ".") || strings.HasSuffix(host, ".test") {
		return true
	}

	_, err := netip.ParseAddr(host)

	return err == nil
}

// copyProject copies the fixture's non-Go files into a temp directory.
func copyProject(t *testing.T) string {
	t.Helper()

	dst := t.TempDir()

	src, err := os.OpenRoot(projectDir)
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = src.Close() }()

	out, err := os.OpenRoot(dst)
	if err != nil {
		t.Fatal(err)
	}

	defer func() { _ = out.Close() }()

	err = fs.WalkDir(src.FS(), ".", func(rel string, entry fs.DirEntry, err error) error {
		if err != nil || strings.HasSuffix(rel, ".go") {
			return err
		}

		if entry.IsDir() {
			return out.MkdirAll(rel, 0o750)
		}

		content, readErr := src.ReadFile(rel)
		if readErr != nil {
			return readErr
		}

		return out.WriteFile(rel, content, 0o600)
	})
	if err != nil {
		t.Fatalf("copy the fixture: %v", err)
	}

	return dst
}

func TestTheFixtureHoldsOnlyAnonymousText(t *testing.T) {
	t.Parallel()

	files, found := scan(t, projectDir)
	t.Logf("files scanned=%d", files)

	if files == 0 {
		t.Fatal("files scanned=0: the fixture scan read nothing")
	}

	for _, v := range found {
		t.Errorf("%s: %s: %q", v.file, v.rule, v.text)
	}

	planted := map[string]struct {
		write   func(dir string) error
		wantHit string
	}{
		ruleHost: {wantHit: ruleHost, write: func(dir string) error {
			return appendTo(filepath.Join(dir, "compose.yaml"), "# see https://registry.example.com/x\n")
		}},
		ruleLocal: {wantHit: ruleLocal, write: func(dir string) error {
			return appendTo(filepath.Join(dir, "compose.yaml"), "# built in /home/someone/src\n")
		}},
		ruleDotEnv: {wantHit: ruleDotEnv, write: func(dir string) error {
			return os.WriteFile(filepath.Join(dir, ".env"), []byte("X=1\n"), 0o600)
		}},
		ruleCorpus: {wantHit: ruleCorpus, write: func(dir string) error {
			return os.WriteFile(filepath.Join(dir, messagesDir, "6.orders.bin.json"), []byte{'{', 0, '}'}, 0o600)
		}},
		ruleImage: {wantHit: ruleImage, write: func(dir string) error {
			return appendTo(filepath.Join(dir, "compose.yaml"), "  extra:\n    image: redis:8-alpine\n")
		}},
	}

	for name, p := range planted {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			dir := copyProject(t)
			if err := p.write(dir); err != nil {
				t.Fatal(err)
			}

			_, hits := scan(t, dir)
			if !slices.ContainsFunc(hits, func(v violation) bool { return v.rule == p.wantHit }) {
				t.Errorf("a planted violation of %q was not found: %v", p.wantHit, hits)
			}
		})
	}
}

// appendTo appends text to a file.
func appendTo(path, text string) error {
	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		return err
	}

	if _, err := file.WriteString(text); err != nil {
		_ = file.Close()

		return err
	}

	return file.Close()
}

func TestTheMigrateJobImportsNoBusClient(t *testing.T) {
	t.Parallel()

	root := filepath.Join("..", "..", "..")
	queue := []string{module + "internal/toyservice/migrate"}
	walked := map[string]bool{}

	for len(queue) > 0 {
		pkg := queue[0]
		queue = queue[1:]

		if walked[pkg] {
			continue
		}

		walked[pkg] = true

		for _, imported := range imports(t, filepath.Join(root, strings.TrimPrefix(pkg, module))) {
			switch {
			case strings.HasPrefix(imported, "github.com/nats-io/"):
				t.Errorf("%s imports %s: the migrate job must not reach the bus", pkg, imported)
			case imported == "os/exec":
				t.Errorf("%s imports os/exec", pkg)
			case strings.HasPrefix(imported, module):
				queue = append(queue, imported)
			default:
			}
		}
	}

	t.Logf("packages walked=%d", len(walked))

	if len(walked) == 0 {
		t.Fatal("no package was walked")
	}
}

// imports returns every import of the non-test Go files in dir.
func imports(t *testing.T, dir string) []string {
	t.Helper()

	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}

	var out []string

	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}

		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, name), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}

		for _, spec := range file.Imports {
			path, err := strconv.Unquote(spec.Path.Value)
			if err != nil {
				t.Fatal(err)
			}

			out = append(out, path)
		}
	}

	return out
}

func TestTheFixtureCarriesEveryProperty(t *testing.T) {
	t.Parallel()

	const (
		compose = "compose.yaml"
		roles   = "variants/roles.yaml"
	)

	properties := []struct {
		id, file, pattern string
	}{
		{"P6 line volume", compose, `image: ${TOY_LINE_IMAGE`},
		{"P6 line seeded by a job", compose, `command: ["line-seed", "41"]`},
		{
			"P6 the seed job gates the service", compose,
			"line-seed:\n        condition: service_completed_successfully",
		},
		{"P14 planted's one message", "messages/1.orders.rmw.json", `"sku":"SKU-RMW"`},
		{"P14 idempotent's one message", "messages/2.orders.set.json", `"sku":"SKU-SET"`},
		{"P14 kvguard's one message", "messages/3.orders.claim.json", `"sku":"SKU-CLAIM"`},
		{"P14 httpguard's one message", "messages/4.orders.quote.json", `"sku":"SKU-QUOTE"`},
		{"P14 headerguard's one message", "messages/5.orders.keyed.json", `"sku":"SKU-KEYED"`},
		{"P16 a header sidecar", "messages/5.orders.keyed.headers", "Idempotency-Key: ord-keyed-1"},
		{"P16 a dotfile", "messages/.format.txt", "<order>.<subject>.<ext>"},
		{"P19 an rw bind", compose, "- ./shared:/shared"},
		{"P20 the target's image volume", "service.Dockerfile", "VOLUME /data"},
		{"P21 the bus, never pulled", compose, "image: nats:2.14-alpine"},
		{"P22 the migrate job", compose, "migrate:\n        condition: service_completed_successfully"},
		{"P23 the password by interpolation", compose, "${TOY_DB_PASSWORD:-toy}"},
		{"P23 the sentinel by interpolation", compose, "TOY_SENTINEL: ${TOY_SENTINEL:-none}"},
		{"P24 a Python client", "variants/clients-python.yaml", pythonClient},
		{"P24 a Node client", "variants/clients-node.yaml", nodeClient},
		{"P25 a sibling", roles, "notifier:"},
		{"P25 an unused service", roles, "networks: [elsewhere]"},
		{"P25 a profile-gated service", roles, "profiles: [extra]"},
		{"P26 a job creating the stream", "variants/job-creates-stream.yaml", `command: ["stream-job"]`},
	}

	t.Logf("properties=%d", len(properties))

	if len(properties) == 0 {
		t.Fatal("properties=0")
	}

	for _, p := range properties {
		content, err := os.ReadFile(p.file)
		if err != nil {
			t.Errorf("%s: %v", p.id, err)

			continue
		}

		if !strings.Contains(string(content), p.pattern) {
			t.Errorf("%s: %s does not hold %q", p.id, p.file, p.pattern)
		}
	}
}

func TestTheCorpusLoads(t *testing.T) {
	t.Parallel()

	loaded, err := corpus.LoadDir(messagesDir)
	if err != nil {
		t.Fatalf("LoadDir() error = %v", err)
	}

	if len(loaded.Messages) != 5 || loaded.Sidecars != 1 || loaded.Skipped != 1 {
		t.Errorf("loaded %d messages, %d sidecars, %d skipped; want 5, 1, 1", len(loaded.Messages),
			loaded.Sidecars, loaded.Skipped)
	}

	for _, c := range toyservice.Consumers() {
		want := 1
		if c.Name == "uncovered" {
			want = 0
		}

		if got := len(corpus.Admitted(loaded.Messages, []string{c.Subject})); got != want {
			t.Errorf("%s admits %d corpus messages, want %d", c.Name, got, want)
		}
	}
}

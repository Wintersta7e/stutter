package audit

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Wintersta7e/stutter/internal/testexec"
)

// ShimMode is what the docker shim does beyond recording its argv.
type ShimMode int

// The shim's modes.
const (
	// ShimPassThrough records each call's argv, then runs the real docker.
	ShimPassThrough ShimMode = iota
	// ShimHoldBuild passes a compose build's model to the real docker but holds the pipe open until
	// the test releases it, so the real compose plugin stays blocked reading its model.
	ShimHoldBuild
	// ShimCanned answers the verbs the invocation names from a table, and passes the rest through.
	ShimCanned
)

// Separators in the shim's argv log: between a call's arguments, and after each call.
const (
	argSeparator  = "\x1f"
	callSeparator = "\x1e\n"
)

// shim is a docker executable first on the binary's PATH.
type shim struct {
	// dir is the directory on PATH; log is the argv log; release ends a held build.
	dir, log, release string
}

// newShim writes the shim for mode in front of the real docker, which it runs by absolute path.
func newShim(t *testing.T, mode ShimMode, canned map[string]string) shim {
	t.Helper()

	docker := lookPath("docker", os.Getenv("PATH"))
	if docker == "" {
		t.Fatal("no docker on PATH for the shim to run")
	}

	dir := t.TempDir()
	s := shim{dir: dir, log: filepath.Join(dir, "argv.log"), release: filepath.Join(dir, "release")}

	var script strings.Builder

	script.WriteString("#!/bin/sh\n")
	script.WriteString(`rec=$(printf '%s\037' "$@")` + "\n")
	script.WriteString(`printf '%s\036\n' "$rec" >> ` + quote(s.log) + "\n")

	if mode == ShimCanned {
		cannedDir := filepath.Join(dir, "canned")
		if err := os.MkdirAll(cannedDir, dirMode); err != nil {
			t.Fatal(err)
		}

		for verb, answer := range canned {
			if err := os.WriteFile(filepath.Join(cannedDir, verb), []byte(answer), fileMode); err != nil {
				t.Fatal(err)
			}
		}

		script.WriteString(`if [ -f ` + quote(cannedDir) + `/"$1" ]; then cat ` + quote(cannedDir) +
			`/"$1"; exit 0; fi` + "\n")
	}

	if mode == ShimHoldBuild {
		script.WriteString(`case " $* " in *" compose "*" build "*)` + "\n")
		script.WriteString(`  { cat; while [ ! -e ` + quote(s.release) + ` ]; do sleep 0.1; done; } | ` +
			quote(docker) + ` "$@"` + "\n")
		script.WriteString("  exit $?\nesac\n")
	}

	script.WriteString("exec " + quote(docker) + ` "$@"` + "\n")
	testexec.WriteScript(t, filepath.Join(dir, "docker"), script.String())

	return s
}

// calls returns every call the shim saw, each as its argv.
func (s shim) calls() ([][]string, string) {
	content, err := os.ReadFile(s.log)
	if err != nil {
		return nil, ""
	}

	var out [][]string

	for record := range strings.SplitSeq(string(content), callSeparator) {
		if record == "" {
			continue
		}

		out = append(out, strings.Split(strings.TrimSuffix(record, argSeparator), argSeparator))
	}

	return out, string(content)
}

// quote is s in single quotes for the shell.
func quote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// lookPath finds an executable regular file named name in an absolute directory of path.
func lookPath(name, path string) string {
	for _, dir := range filepath.SplitList(path) {
		if dir == "" || !filepath.IsAbs(dir) {
			continue
		}

		candidate := filepath.Join(dir, name)

		info, err := os.Stat(candidate) //nolint:gosec // a PATH entry of the test's own environment.
		if err == nil && info.Mode().IsRegular() && info.Mode().Perm()&0o111 != 0 {
			return candidate
		}
	}

	return ""
}

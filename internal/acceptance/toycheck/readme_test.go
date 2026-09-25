package toycheck_test

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// readmeHeading opens the README section whose block is a pasted toy run.
const readmeHeading = "## What a run looks like"

// readmeBlock is the fenced block under the README's run heading, its command line and blank lines
// left out.
func readmeBlock(t *testing.T) []string {
	t.Helper()

	content, err := os.ReadFile(filepath.Join("..", "..", "..", "README.md"))
	if err != nil {
		t.Fatalf("read the README: %v", err)
	}

	_, section, found := strings.Cut(string(content), readmeHeading)
	if !found {
		t.Fatalf("the README has no %q section", readmeHeading)
	}

	_, fenced, _ := strings.Cut(section, "```\n")
	block, _, _ := strings.Cut(fenced, "```")

	var lines []string

	for line := range strings.SplitSeq(block, "\n") {
		if strings.TrimSpace(line) == "" || strings.HasPrefix(line, "$ ") {
			continue
		}

		lines = append(lines, line)
	}

	return lines
}

// normalised is the shared run's stdout with the project copy's path and name as the README spells
// them: the copy lives in a test's temp directory under a name unique to the run.
func normalised(state *toyState) []string {
	text := strings.ReplaceAll(state.result.Stdout, state.project.Dir, "<project>")
	text = strings.ReplaceAll(text, filepath.Base(state.project.Dir), "toy")

	return strings.Split(text, "\n")
}

func TestTheReadmeRunIsAToyRun(t *testing.T) {
	t.Parallel()

	block := readmeBlock(t)
	stdout := normalised(sharedToy(t))

	t.Logf("README lines compared=%d", len(block))

	if len(block) == 0 {
		t.Fatal("the README's run block is empty")
	}

	for _, line := range block {
		if !slices.Contains(stdout, line) {
			t.Errorf("the README shows a line the toy run did not print: %q", line)
		}
	}

	if t.Failed() {
		t.Logf("the toy run printed, as the README spells paths:\n%s", strings.Join(stdout, "\n"))
	}
}

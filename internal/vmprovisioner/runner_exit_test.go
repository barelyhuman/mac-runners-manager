package vmprovisioner

import (
	"strings"
	"testing"
)

func TestParseRunnerExitOutput(t *testing.T) {
	exited, logText, err := parseRunnerExitOutput("running")
	if err != nil {
		t.Fatalf("running: %v", err)
	}
	if exited || logText != "" {
		t.Fatalf("running: exited=%v log=%q", exited, logText)
	}

	const rejection = "An error occurred: Runner version v2.335.1 is deprecated and cannot receive messages."
	exited, logText, err = parseRunnerExitOutput("exited\n" + rejection + "\n")
	if err != nil {
		t.Fatalf("exited: %v", err)
	}
	if !exited {
		t.Fatal("expected exited")
	}
	if logText != rejection {
		t.Fatalf("log = %q", logText)
	}

	if _, _, err := parseRunnerExitOutput("bogus"); err == nil {
		t.Fatal("expected an error for an unexpected status")
	}
}

func TestRunnerExitCommand_ReadsRunnerLogAndDiag(t *testing.T) {
	cmd := runnerExitCommand("~/action-runner")
	if !strings.Contains(cmd, "~/action-runner/runner.log") {
		t.Fatalf("command does not read runner.log: %s", cmd)
	}
	if !strings.Contains(cmd, "~/action-runner/_diag/") {
		t.Fatalf("command does not read diag logs: %s", cmd)
	}
}

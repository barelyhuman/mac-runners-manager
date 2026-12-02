package main

import (
	"strings"
	"testing"
)

func TestRenderLaunchAgentPlist(t *testing.T) {
	plist, err := renderLaunchAgentPlist(launchAgentConfig{
		Label: "com.barelyhuman.mac-runners-manager",
		ProgramArguments: []string{
			"/usr/local/bin/manager",
			"-config", "/Users/me/config.js",
			"-base-image", "golden",
			"-state-dir", "/Users/me/state",
			"-ssh-password", "p&ass<word>",
		},
		WorkingDirectory:  "/Users/me",
		Environment:       map[string]string{"PATH": "/opt/homebrew/bin:/usr/bin", "GITHUB_PAT": "secret&token"},
		StandardOutPath:   "/Users/me/Library/Logs/mac-runners-manager/stdout.log",
		StandardErrorPath: "/Users/me/Library/Logs/mac-runners-manager/stderr.log",
		ThrottleInterval:  10,
	})
	if err != nil {
		t.Fatalf("render: %v", err)
	}
	got := string(plist)

	mustContain := []string{
		`<?xml version="1.0" encoding="UTF-8"?>`,
		`<key>Label</key>`,
		`<string>com.barelyhuman.mac-runners-manager</string>`,
		`<string>/usr/local/bin/manager</string>`,
		`<string>-config</string>`,
		`<string>/Users/me/config.js</string>`,
		`<string>p&amp;ass&lt;word&gt;</string>`,
		`<key>RunAtLoad</key>`,
		`<true/>`,
		`<key>KeepAlive</key>`,
		`<key>ThrottleInterval</key>`,
		`<integer>10</integer>`,
		`<string>secret&amp;token</string>`,
		`<key>PATH</key>`,
		`<key>WorkingDirectory</key>`,
		`<string>/Users/me</string>`,
	}
	for _, want := range mustContain {
		if !strings.Contains(got, want) {
			t.Errorf("plist missing %q\n%s", want, got)
		}
	}
}

func TestServiceEnvListRejectsInvalid(t *testing.T) {
	var env serviceEnvList
	if err := env.Set("NOT_A_PAIR"); err == nil {
		t.Fatal("expected error for missing =")
	}
	if err := env.Set("FOO=bar"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := env.Set("BAZ=qux=extra"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if got := env.String(); got != "FOO=bar, BAZ=qux=extra" {
		t.Fatalf("String() = %q", got)
	}
}

func TestSplitInstallServiceArgs(t *testing.T) {
	installer, passthrough := splitInstallServiceArgs([]string{
		"-config", "c.js", "-base-image", "golden", "--", "-verbose", "-tail-runner-logs",
	})
	if got := strings.Join(installer, " "); got != "-config c.js -base-image golden" {
		t.Fatalf("installer = %q", got)
	}
	if got := strings.Join(passthrough, " "); got != "-verbose -tail-runner-logs" {
		t.Fatalf("passthrough = %q", got)
	}

	installer, passthrough = splitInstallServiceArgs([]string{"-load", "-config", "c.js"})
	if len(passthrough) != 0 {
		t.Fatalf("expected no passthrough, got %v", passthrough)
	}
	if got := strings.Join(installer, " "); got != "-load -config c.js" {
		t.Fatalf("installer = %q", got)
	}
}

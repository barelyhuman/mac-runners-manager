package main

import (
	"bytes"
	"encoding/xml"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
)

const defaultServiceLabel = "com.barelyhuman.mac-runners-manager"

// serviceEnvList collects repeated -env KEY=VALUE flags for the launchd plist.
type serviceEnvList []string

func (s *serviceEnvList) String() string {
	return strings.Join(*s, ", ")
}

func (s *serviceEnvList) Set(v string) error {
	if !strings.Contains(v, "=") {
		return fmt.Errorf("expected KEY=VALUE, got %q", v)
	}
	*s = append(*s, v)
	return nil
}

// splitInstallServiceArgs separates installer flags from an optional `--`
// passthrough. Everything after `--` is appended verbatim to the LaunchAgent
// ProgramArguments (after the resolved manager flags), so future/extra run
// options can be baked into the service without updating install-service.
func splitInstallServiceArgs(args []string) (installerArgs, passthrough []string) {
	for i, arg := range args {
		if arg == "--" {
			return args[:i], append([]string(nil), args[i+1:]...)
		}
	}
	return args, nil
}

func runInstallService(args []string) error {
	installerArgs, passthrough := splitInstallServiceArgs(args)

	fs := flag.NewFlagSet("install-service", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	// Manager run flags — each one that is set is written into the
	// LaunchAgent's ProgramArguments so launchd starts the manager with the
	// same options you pass here (including -config).
	configPath := fs.String("config", "config.js", "path to the JS config file (resolved to an absolute path and baked into the LaunchAgent command)")
	tartBinary := fs.String("tart-binary", "tart", "path to the tart CLI binary")
	baseImage := fs.String("base-image", "", "golden Tart image to clone for each ephemeral VM (required)")
	stateDir := fs.String("state-dir", "", "scratch directory for per-VM state and logs (default: ~/Library/Application Support/mac-runners-manager)")
	netBridged := fs.String("net-bridged", "", "host network interface to bridge VMs onto")
	verbose := fs.Bool("verbose", false, "enable debug logging")
	sshUser := fs.String("ssh-user", "", "SSH user for VM guests (omit to use config sshCredentials)")
	sshPassword := fs.String("ssh-password", "", "SSH password for VM guests (prefer config/keychain over embedding here)")
	sshKeyPath := fs.String("ssh-key", "", "path to a PEM-encoded private key for VM guest SSH")
	tailRunnerLogs := fs.Bool("tail-runner-logs", false, "stream each runner's diagnostic logs to the agent's stdout")
	vmMemory := fs.Int("vm-memory", 0, "VM memory size in megabytes")
	dbPath := fs.String("db", "", "path to SQLite database")

	// Installer-only flags — control the plist/job, not the manager process.
	label := fs.String("label", defaultServiceLabel, "launchd job label (also used as the plist filename)")
	plistPath := fs.String("plist", "", "path to write the LaunchAgent plist (default: ~/Library/LaunchAgents/<label>.plist)")
	logDir := fs.String("log-dir", "", "directory for stdout/stderr logs (default: ~/Library/Logs/mac-runners-manager)")
	binaryPath := fs.String("binary", "", "absolute path to the manager binary (default: this executable)")
	printOnly := fs.Bool("print", false, "print the plist to stdout instead of writing it")
	load := fs.Bool("load", false, "bootstrap the LaunchAgent with launchctl after writing the plist")
	var envVars serviceEnvList
	fs.Var(&envVars, "env", "environment variable to set in the service as KEY=VALUE (repeatable)")

	fs.Usage = func() {
		fmt.Fprintf(fs.Output(), `Usage:
  manager install-service [installer flags] [manager flags] [-- extra manager args...]

Manager flags (-config, -base-image, -verbose, ...) are baked into the
LaunchAgent ProgramArguments so launchd runs the manager with those options.
Anything after -- is appended as-is.

`)
		fs.PrintDefaults()
	}

	if err := fs.Parse(installerArgs); err != nil {
		if err == flag.ErrHelp {
			return nil
		}
		return err
	}
	if *baseImage == "" {
		return fmt.Errorf("-base-image is required")
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("resolve home directory: %w", err)
	}

	exe, err := resolveBinary(*binaryPath)
	if err != nil {
		return err
	}

	absConfig, err := filepath.Abs(*configPath)
	if err != nil {
		return fmt.Errorf("resolve -config: %w", err)
	}
	if _, err := os.Stat(absConfig); err != nil {
		return fmt.Errorf("-config %s: %w", absConfig, err)
	}

	resolvedStateDir := *stateDir
	if resolvedStateDir == "" {
		resolvedStateDir = filepath.Join(home, "Library", "Application Support", "mac-runners-manager")
	} else {
		resolvedStateDir, err = filepath.Abs(resolvedStateDir)
		if err != nil {
			return fmt.Errorf("resolve -state-dir: %w", err)
		}
	}

	resolvedLogDir := *logDir
	if resolvedLogDir == "" {
		resolvedLogDir = filepath.Join(home, "Library", "Logs", "mac-runners-manager")
	} else {
		resolvedLogDir, err = filepath.Abs(resolvedLogDir)
		if err != nil {
			return fmt.Errorf("resolve -log-dir: %w", err)
		}
	}

	resolvedPlist := *plistPath
	if resolvedPlist == "" {
		resolvedPlist = filepath.Join(home, "Library", "LaunchAgents", *label+".plist")
	} else {
		resolvedPlist, err = filepath.Abs(resolvedPlist)
		if err != nil {
			return fmt.Errorf("resolve -plist: %w", err)
		}
	}

	if *sshKeyPath != "" {
		*sshKeyPath, err = filepath.Abs(*sshKeyPath)
		if err != nil {
			return fmt.Errorf("resolve -ssh-key: %w", err)
		}
	}
	if *dbPath != "" {
		*dbPath, err = filepath.Abs(*dbPath)
		if err != nil {
			return fmt.Errorf("resolve -db: %w", err)
		}
	}

	programArgs := []string{
		exe,
		"-config", absConfig,
		"-base-image", *baseImage,
		"-state-dir", resolvedStateDir,
	}
	if *tartBinary != "tart" {
		absTart, err := filepath.Abs(*tartBinary)
		if err != nil {
			return fmt.Errorf("resolve -tart-binary: %w", err)
		}
		programArgs = append(programArgs, "-tart-binary", absTart)
	} else if resolved, err := exec.LookPath("tart"); err == nil {
		programArgs = append(programArgs, "-tart-binary", resolved)
	}
	if *netBridged != "" {
		programArgs = append(programArgs, "-net-bridged", *netBridged)
	}
	if *verbose {
		programArgs = append(programArgs, "-verbose")
	}
	if *sshUser != "" {
		programArgs = append(programArgs, "-ssh-user", *sshUser)
	}
	if *sshPassword != "" {
		programArgs = append(programArgs, "-ssh-password", *sshPassword)
	}
	if *sshKeyPath != "" {
		programArgs = append(programArgs, "-ssh-key", *sshKeyPath)
	}
	if *tailRunnerLogs {
		programArgs = append(programArgs, "-tail-runner-logs")
	}
	if *vmMemory > 0 {
		programArgs = append(programArgs, "-vm-memory", strconv.Itoa(*vmMemory))
	}
	if *dbPath != "" {
		programArgs = append(programArgs, "-db", *dbPath)
	}
	programArgs = append(programArgs, passthrough...)

	env := map[string]string{
		"PATH": "/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
	}
	for _, pair := range envVars {
		key, value, _ := strings.Cut(pair, "=")
		env[key] = value
	}

	plist, err := renderLaunchAgentPlist(launchAgentConfig{
		Label:             *label,
		ProgramArguments:  programArgs,
		WorkingDirectory:  filepath.Dir(absConfig),
		Environment:       env,
		StandardOutPath:   filepath.Join(resolvedLogDir, "stdout.log"),
		StandardErrorPath: filepath.Join(resolvedLogDir, "stderr.log"),
		ThrottleInterval:  10,
	})
	if err != nil {
		return err
	}

	if *printOnly {
		os.Stdout.Write(plist)
		return nil
	}

	if err := os.MkdirAll(filepath.Dir(resolvedPlist), 0o755); err != nil {
		return fmt.Errorf("create LaunchAgents dir: %w", err)
	}
	if err := os.MkdirAll(resolvedLogDir, 0o755); err != nil {
		return fmt.Errorf("create log dir: %w", err)
	}
	if err := os.MkdirAll(resolvedStateDir, 0o700); err != nil {
		return fmt.Errorf("create state dir: %w", err)
	}
	if err := os.WriteFile(resolvedPlist, plist, 0o644); err != nil {
		return fmt.Errorf("write plist: %w", err)
	}
	fmt.Printf("Wrote LaunchAgent plist to %s\n", resolvedPlist)
	fmt.Printf("Command: %s\n", strings.Join(quoteArgs(programArgs), " "))

	if *load {
		if err := launchctlBootstrap(resolvedPlist); err != nil {
			return err
		}
		fmt.Printf("Loaded service %s (starts at login and restarts on exit)\n", *label)
		fmt.Printf("Logs: %s\n", resolvedLogDir)
		return nil
	}

	fmt.Println("To load it now (and on future logins):")
	fmt.Printf("  launchctl bootstrap \"gui/$(id -u)\" %s\n", resolvedPlist)
	fmt.Println("Or re-run with -load.")
	return nil
}

// quoteArgs shell-quotes args that contain spaces for display only.
func quoteArgs(args []string) []string {
	out := make([]string, len(args))
	for i, arg := range args {
		if strings.ContainsAny(arg, " \t\"'") {
			out[i] = strconv.Quote(arg)
		} else {
			out[i] = arg
		}
	}
	return out
}

func runUninstallService(args []string) error {
	fs := flag.NewFlagSet("uninstall-service", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	label := fs.String("label", defaultServiceLabel, "launchd job label")
	plistPath := fs.String("plist", "", "path to the LaunchAgent plist (default: ~/Library/LaunchAgents/<label>.plist)")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return nil
		}
		return err
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return fmt.Errorf("resolve home directory: %w", err)
	}
	resolvedPlist := *plistPath
	if resolvedPlist == "" {
		resolvedPlist = filepath.Join(home, "Library", "LaunchAgents", *label+".plist")
	} else {
		resolvedPlist, err = filepath.Abs(resolvedPlist)
		if err != nil {
			return fmt.Errorf("resolve -plist: %w", err)
		}
	}

	if err := launchctlBootout(resolvedPlist); err != nil {
		// bootout fails when the job isn't loaded; keep going so uninstall is idempotent.
		fmt.Fprintf(os.Stderr, "note: launchctl bootout: %v\n", err)
	} else {
		fmt.Printf("Unloaded service %s\n", *label)
	}

	if err := os.Remove(resolvedPlist); err != nil {
		if os.IsNotExist(err) {
			fmt.Printf("No plist at %s\n", resolvedPlist)
			return nil
		}
		return fmt.Errorf("remove plist: %w", err)
	}
	fmt.Printf("Removed %s\n", resolvedPlist)
	return nil
}

func resolveBinary(override string) (string, error) {
	if override != "" {
		abs, err := filepath.Abs(override)
		if err != nil {
			return "", fmt.Errorf("resolve -binary: %w", err)
		}
		return abs, nil
	}
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("resolve current executable: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	return exe, nil
}

type launchAgentConfig struct {
	Label             string
	ProgramArguments  []string
	WorkingDirectory  string
	Environment       map[string]string
	StandardOutPath   string
	StandardErrorPath string
	ThrottleInterval  int
}

func renderLaunchAgentPlist(cfg launchAgentConfig) ([]byte, error) {
	var buf bytes.Buffer
	buf.WriteString(`<?xml version="1.0" encoding="UTF-8"?>` + "\n")
	buf.WriteString(`<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">` + "\n")
	buf.WriteString(`<plist version="1.0">` + "\n")
	buf.WriteString(`<dict>` + "\n")
	writePlistString(&buf, "Label", cfg.Label)
	buf.WriteString("\t<key>ProgramArguments</key>\n\t<array>\n")
	for _, arg := range cfg.ProgramArguments {
		buf.WriteString("\t\t<string>")
		if err := xml.EscapeText(&buf, []byte(arg)); err != nil {
			return nil, err
		}
		buf.WriteString("</string>\n")
	}
	buf.WriteString("\t</array>\n")
	writePlistString(&buf, "WorkingDirectory", cfg.WorkingDirectory)
	if len(cfg.Environment) > 0 {
		buf.WriteString("\t<key>EnvironmentVariables</key>\n\t<dict>\n")
		// Stable order isn't required by launchd; keep PATH first for readability.
		if path, ok := cfg.Environment["PATH"]; ok {
			writePlistStringIndent(&buf, "PATH", path, "\t\t")
		}
		for key, value := range cfg.Environment {
			if key == "PATH" {
				continue
			}
			writePlistStringIndent(&buf, key, value, "\t\t")
		}
		buf.WriteString("\t</dict>\n")
	}
	writePlistString(&buf, "StandardOutPath", cfg.StandardOutPath)
	writePlistString(&buf, "StandardErrorPath", cfg.StandardErrorPath)
	buf.WriteString("\t<key>RunAtLoad</key>\n\t<true/>\n")
	buf.WriteString("\t<key>KeepAlive</key>\n\t<true/>\n")
	buf.WriteString(fmt.Sprintf("\t<key>ThrottleInterval</key>\n\t<integer>%d</integer>\n", cfg.ThrottleInterval))
	buf.WriteString(`</dict>` + "\n</plist>\n")
	return buf.Bytes(), nil
}

func writePlistString(buf *bytes.Buffer, key, value string) {
	writePlistStringIndent(buf, key, value, "\t")
}

func writePlistStringIndent(buf *bytes.Buffer, key, value, indent string) {
	buf.WriteString(indent + "<key>")
	xml.EscapeText(buf, []byte(key))
	buf.WriteString("</key>\n")
	buf.WriteString(indent + "<string>")
	xml.EscapeText(buf, []byte(value))
	buf.WriteString("</string>\n")
}

func launchctlBootstrap(plistPath string) error {
	domain, err := guiDomain()
	if err != nil {
		return err
	}
	// Replace an existing job so re-install is idempotent.
	_ = exec.Command("launchctl", "bootout", domain, plistPath).Run()
	cmd := exec.Command("launchctl", "bootstrap", domain, plistPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("launchctl bootstrap: %w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func launchctlBootout(plistPath string) error {
	domain, err := guiDomain()
	if err != nil {
		return err
	}
	cmd := exec.Command("launchctl", "bootout", domain, plistPath)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%w (%s)", err, strings.TrimSpace(string(out)))
	}
	return nil
}

func guiDomain() (string, error) {
	u, err := user.Current()
	if err != nil {
		return "", fmt.Errorf("resolve current user: %w", err)
	}
	return "gui/" + u.Uid, nil
}

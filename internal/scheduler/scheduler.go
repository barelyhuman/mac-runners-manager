package scheduler

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/barelyhuman/mac-runners-manager/internal/store"
)

const (
	// provisioningTimeout is the total budget for a VM to go from Provisioning
	// to Running (boot + IP + SSH + download + launch + GitHub confirmation).
	provisioningTimeout = 3 * time.Minute
	instanceNamePrefix  = "mac-runners-manager-"

	// githubOfflineGrace bounds how long a Running VM may be reported
	// offline/missing by GitHub before it's drained. Short transient
	// blips (a slow status update after a job finishes) shouldn't cause
	// a healthy runner to be torn down mid-flight.
	githubOfflineGrace = 1 * time.Minute

	// runnerIdleGrace bounds how long a Running VM may have its runner
	// reported as online but not busy before it's drained. This reclaims
	// VMs whose ephemeral runner has self-deregistered but whose Tart
	// hypervisor process is still alive.
	runnerIdleGrace = 1 * time.Minute

	// runnerOnlineTimeout is how long we wait after launching run.sh for
	// GitHub to report the runner online. If this elapses and the guest
	// log does not show a version rejection, we assume the JIT config
	// expired and retry with a fresh one.
	runnerOnlineTimeout = 90 * time.Second

	// jitRetryMax is the maximum number of JIT regeneration attempts.
	jitRetryMax = 2

	// sshReadyWait is the maximum time to wait for a guest SSH daemon to
	// accept connections after its IP has been resolved.
	sshReadyWait = 2 * time.Minute
)

// idGenerator produces unique instance name suffixes. Overridable in tests
// for deterministic output.
type idGenerator func() string

// Scheduler owns the fixed-size VM pool and runs the periodic
// demand -> allocation -> provisioning loop.
type Scheduler struct {
	demand        DemandSource
	provisioner   VMProvisioner
	registrar     RunnerRegistrar
	runnerStatus  RunnerStatusChecker
	runnerCleaner RunnerCleaner
	guestRunner   GuestRunnerProvisioner
	auth          func(ctx context.Context) (string, error)
	priority      PriorityFunc
	targets       []TargetRef
	baseImage     string
	tickEvery     time.Duration
	genID         idGenerator
	store         *store.Store
	debug         *log.Logger
	forceSpawn    bool
	runnerVersion string
	vmMemoryMB    int
	tailLogs      bool

	mu  sync.Mutex
	vms []*VM
}

// Config bundles the dependencies and settings needed to construct a
// Scheduler.
type Config struct {
	Demand        DemandSource
	Provisioner   VMProvisioner
	Registrar     RunnerRegistrar
	RunnerStatus  RunnerStatusChecker
	RunnerCleaner RunnerCleaner
	GuestRunner   GuestRunnerProvisioner
	Targets       []TargetRef
	Priority      PriorityFunc
	PoolSize      int
	TickEvery     time.Duration
	BaseImage     string
	RunnerVersion string
	// Debug receives verbose tracing of the tick loop's decisions. Nil
	// disables debug logging.
	Debug *log.Logger
	// ForceSpawn, when true and exactly one target is configured, fills the
	// entire idle pool with runners for that target once at startup,
	// bypassing queued-job demand entirely. Ignored with multiple targets.
	ForceSpawn bool
	// VMMemoryMB sets the memory size of each cloned VM in megabytes.
	// Zero means "leave the base image's default".
	VMMemoryMB int
	// TailLogs starts a background goroutine per Running VM that streams
	// the runner diagnostic logs back to the agent's stdout.
	TailLogs bool
	// Store persists runner state across restarts. If nil, the scheduler
	// falls back to purely in-memory management without orphan recovery.
	Store *store.Store
}

// New constructs a Scheduler with a fixed-size pool of idle VM slots.
func New(cfg Config) *Scheduler {
	vms := make([]*VM, cfg.PoolSize)
	for i := range vms {
		vms[i] = &VM{State: Idle}
	}
	debug := cfg.Debug
	if debug == nil {
		debug = log.New(io.Discard, "", 0)
	}
	if cfg.ForceSpawn {
		log.Printf("scheduler: WARNING: forceSpawn is enabled; VMs will be provisioned regardless of queued-job demand")
	}
	return &Scheduler{
		demand:        cfg.Demand,
		provisioner:   cfg.Provisioner,
		registrar:     cfg.Registrar,
		runnerStatus:  cfg.RunnerStatus,
		runnerCleaner: cfg.RunnerCleaner,
		guestRunner:   cfg.GuestRunner,
		priority:      cfg.Priority,
		targets:       cfg.Targets,
		baseImage:     cfg.BaseImage,
		tickEvery:     cfg.TickEvery,
		vms:           vms,
		genID:         defaultIDGenerator,
		store:         cfg.Store,
		debug:         debug,
		forceSpawn:    cfg.ForceSpawn,
		runnerVersion: cfg.RunnerVersion,
		vmMemoryMB:    cfg.VMMemoryMB,
		tailLogs:      cfg.TailLogs,
	}
}

func defaultIDGenerator() string {
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}

// Run starts the scheduler loop. It blocks until ctx is cancelled, at which
// point it stops ticking, gracefully tears down every non-Idle VM (Tart's
// vmnet networking leaves stale bridge/ARP state behind if a VM is killed
// without going through `tart stop`), and returns.
func (s *Scheduler) Run(ctx context.Context) error {
	s.ReconcileOnStartup(ctx)

	if s.forceSpawn {
		s.forceSpawnOnStartup(ctx)
	}

	ticker := time.NewTicker(s.tickEvery)
	defer ticker.Stop()

	cleanupTicker := time.NewTicker(2 * time.Minute)
	defer cleanupTicker.Stop()

	for {
		select {
		case <-ctx.Done():
			s.shutdown()
			return nil
		case <-ticker.C:
			if err := s.Tick(ctx); err != nil {
				log.Printf("scheduler: tick error: %v", err)
			}
		case <-cleanupTicker.C:
			if err := s.cleanup(ctx); err != nil {
				log.Printf("scheduler: cleanup error: %v", err)
			}
		}
	}
}

// shutdown gracefully stops and deletes every non-Idle VM. It uses a fresh
// context since the one passed to Run has already been cancelled by the
// time this runs.
func (s *Scheduler) shutdown() {
	s.mu.Lock()
	snapshot := make([]*VM, len(s.vms))
	copy(snapshot, s.vms)
	s.mu.Unlock()

	ctx := context.Background()
	for _, vm := range snapshot {
		if vm.State == Idle {
			continue
		}
		log.Printf("scheduler: shutting down, draining %s (was %s)", vm.InstanceName, vm.State)
		s.drain(ctx, vm)
	}
}

// ReconcileOnStartup checks for orphan VMs from a previous run.  If a store
// is configured, it cross-references the DB with the live Tart VMs and
// cleans up any runner whose VM is gone but whose GitHub registration
// remains.  Live VMs from a previous run are left alone to finish and
// self-deregister.
func (s *Scheduler) ReconcileOnStartup(ctx context.Context) {
	names, err := s.provisioner.List(ctx)
	if err != nil {
		log.Printf("scheduler: startup reconciliation failed to list VMs: %v", err)
		return
	}

	tartSet := make(map[string]struct{}, len(names))
	for _, n := range names {
		tartSet[n] = struct{}{}
	}

	if s.store != nil {
		active, err := s.store.ListActive()
		if err != nil {
			log.Printf("scheduler: startup: failed to list active DB entries: %v", err)
		} else {
			for _, r := range active {
				if _, ok := tartSet[r.InstanceName]; ok {
					log.Printf("scheduler: startup: found live VM %s from previous run (will finish and self-deregister)", r.InstanceName)
					continue
				}
				log.Printf("scheduler: startup: orphan runner %s (VM gone), cleaning up GitHub registration", r.InstanceName)
				s.cleanupRunner(ctx, r)
			}
		}
	}

	// Warn about Tart VMs that aren't tracked in the DB at all.
	var unmanaged []string
	if s.store != nil {
		active, _ := s.store.ListActive()
		activeSet := make(map[string]struct{}, len(active))
		for _, r := range active {
			activeSet[r.InstanceName] = struct{}{}
		}
		for _, n := range names {
			if strings.HasPrefix(n, instanceNamePrefix) {
				if _, ok := activeSet[n]; !ok {
					unmanaged = append(unmanaged, n)
				}
			}
		}
	} else {
		for _, n := range names {
			if strings.HasPrefix(n, instanceNamePrefix) {
				unmanaged = append(unmanaged, n)
			}
		}
	}

	if len(unmanaged) > 0 {
		log.Printf("scheduler: WARNING: found %d unmanaged orphan VM(s): %v", len(unmanaged), unmanaged)
		log.Printf("scheduler: please stop and delete these VMs manually, then restart the agent")
	}
}

// Tick runs one scheduling cycle: reconcile existing VM states, poll demand,
// apply the priority function, compute an allocation, and kick off
// provisioning for winning targets.
func (s *Scheduler) Tick(ctx context.Context) error {
	s.reconcileVMStates(ctx)

	snapshots, err := s.demand.Poll(ctx, s.targets)
	if err != nil {
		return fmt.Errorf("poll demand: %w", err)
	}
	for _, snap := range snapshots {
		s.debug.Printf("scheduler: demand %s: %d queued job(s)", snap.Target.Key(), snap.QueuedJobs)
	}

	idle := s.idleCount()
	s.debug.Printf("scheduler: %d idle VM(s) in pool", idle)

	var allocation map[string]int
	if len(s.targets) == 1 {
		allocation = s.allocateSingleTarget(idle, snapshots)
		s.debug.Printf("scheduler: single target, skipping priority()/weighting")
	} else {
		demands := s.buildDemands(snapshots)
		allocation = Allocate(idle, demands)
	}
	s.debug.Printf("scheduler: computed allocation: %s", formatAllocation(allocation))

	return s.applyAllocation(ctx, allocation)
}

// formatAllocation renders an allocation map in a stable, human-readable
// order for debug logging.
func formatAllocation(allocation map[string]int) string {
	if len(allocation) == 0 {
		return "(none)"
	}
	keys := make([]string, 0, len(allocation))
	for k := range allocation {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", k, allocation[k]))
	}
	return fmt.Sprintf("%v", parts)
}

// forceSpawnOnStartup immediately provisions every idle VM in the pool for
// the single configured target, ignoring queued-job demand entirely. This is
// a one-shot startup action for configs where GitHub's queued-job signal
// can't be trusted to fill the pool on its own; normal demand-based
// allocation resumes on subsequent ticks. No-op with zero or multiple
// targets.
func (s *Scheduler) forceSpawnOnStartup(ctx context.Context) {
	if len(s.targets) != 1 {
		s.debug.Printf("scheduler: forceSpawn is only supported with exactly one target, skipping")
		return
	}
	idle := s.idleCount()
	if idle <= 0 {
		return
	}
	target := s.targets[0]
	s.debug.Printf("scheduler: forceSpawn enabled, provisioning %d VM(s) for %s at startup", idle, target.Key())
	if err := s.applyAllocation(ctx, map[string]int{target.Key(): idle}); err != nil {
		log.Printf("scheduler: forceSpawn provisioning failed: %v", err)
	}
}

// allocateSingleTarget skips weighting/apportionment entirely: with only one
// target there's nothing to share the pool with, so it gets all idle
// capacity, still bounded by its own queued job count.
func (s *Scheduler) allocateSingleTarget(idle int, snapshots []DemandSnapshot) map[string]int {
	if idle <= 0 || len(snapshots) == 0 {
		return map[string]int{}
	}
	snap := snapshots[0]
	n := idle
	if snap.QueuedJobs < n {
		n = snap.QueuedJobs
	}
	if n <= 0 {
		return map[string]int{}
	}
	return map[string]int{snap.Target.Key(): n}
}

func (s *Scheduler) buildDemands(snapshots []DemandSnapshot) []Demand {
	weights := s.resolveWeights(snapshots)

	demands := make([]Demand, 0, len(snapshots))
	for _, snap := range snapshots {
		w := weights[snap.Target.Key()]
		demands = append(demands, Demand{
			Target:     snap.Target,
			Weight:     w,
			QueuedJobs: snap.QueuedJobs,
		})
	}
	return demands
}

// resolveWeights returns weight-per-target, using the JS priority() hook if
// configured, falling back to raw QueuedJobs counts otherwise.
func (s *Scheduler) resolveWeights(snapshots []DemandSnapshot) map[string]float64 {
	defaults := make(map[string]float64, len(snapshots))
	for _, snap := range snapshots {
		defaults[snap.Target.Key()] = float64(snap.QueuedJobs)
	}

	if s.priority == nil {
		s.debug.Printf("scheduler: no priority() configured, using default weighting (weight = queuedJobs)")
		return defaults
	}

	state := SchedulerState{
		FreeVMCount: s.idleCount(),
		Targets:     make([]TargetDemand, 0, len(snapshots)),
	}
	for _, snap := range snapshots {
		state.Targets = append(state.Targets, TargetDemand{
			Owner:      snap.Target.Owner,
			Repo:       snap.Target.Repo,
			QueuedJobs: snap.QueuedJobs,
		})
	}

	weights, err := s.priority(state)
	if err != nil {
		log.Printf("scheduler: priority() failed, falling back to default weighting: %v", err)
		return defaults
	}
	if len(weights) == 0 {
		s.debug.Printf("scheduler: priority() returned no weights, using default weighting")
		return defaults
	}
	s.debug.Printf("scheduler: priority() returned weights: %v", weights)
	return weights
}

func (s *Scheduler) idleCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, vm := range s.vms {
		if vm.State == Idle {
			n++
		}
	}
	return n
}

// applyAllocation provisions one idle VM per winning target. Provisioning is
// fire-and-forget for this tick; confirmation happens via reconcileVMStates
// on a later tick, keeping each tick fast and non-blocking.
func (s *Scheduler) applyAllocation(ctx context.Context, allocation map[string]int) error {
	targetsByKey := make(map[string]TargetRef, len(s.targets))
	for _, t := range s.targets {
		targetsByKey[t.Key()] = t
	}

	for key, count := range allocation {
		target, ok := targetsByKey[key]
		if !ok {
			continue
		}
		for i := 0; i < count; i++ {
			vm := s.claimIdleVM()
			if vm == nil {
				s.debug.Printf("scheduler: pool exhausted, could not claim VM %d/%d for %s", i+1, count, key)
				break // pool exhausted this tick
			}
			s.debug.Printf("scheduler: provisioning VM for %s", key)
			if err := s.provision(ctx, vm, target); err != nil {
				log.Printf("scheduler: provisioning for %s failed: %v", key, err)
				s.mu.Lock()
				vm.State = Failed
				s.mu.Unlock()
			}
		}
	}
	return nil
}

// claimIdleVM atomically finds and reserves one Idle VM, marking it
// Provisioning with no target yet assigned (set by the caller next).
func (s *Scheduler) claimIdleVM() *VM {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, vm := range s.vms {
		if vm.State == Idle {
			vm.State = Provisioning
			return vm
		}
	}
	return nil
}

// maxInstanceNameLen matches GitHub's runner name limit (64 chars), which is
// stricter than any Tart VM naming constraint, so it governs the shared name
// used for both.
const maxInstanceNameLen = 64

// buildInstanceName derives a name safe to use as both a Tart VM name and a
// GitHub runner name: alphanumerics/hyphens only, <=64 chars. GitHub rejects
// '/' (present in TargetRef.Key()) and names over 64 chars.
func buildInstanceName(target TargetRef, id string) string {
	sanitizedKey := targetNameSanitizer.ReplaceAllString(target.Key(), "")
	suffix := "-" + id
	prefixBudget := maxInstanceNameLen - len(instanceNamePrefix) - len(suffix)
	if prefixBudget < 0 {
		prefixBudget = 0
	}
	if len(sanitizedKey) > prefixBudget {
		sanitizedKey = sanitizedKey[:prefixBudget]
	}
	return instanceNamePrefix + sanitizedKey + suffix
}

var targetNameSanitizer = regexp.MustCompile(`[^a-zA-Z0-9_-]+`)

func (s *Scheduler) provision(ctx context.Context, vm *VM, target TargetRef) error {
	instanceName := buildInstanceName(target, s.genID())
	// Generate JIT config eagerly; if provisioning is fast (pre-baked image)
	// this JIT is used immediately. If the VM takes too long to boot, the
	// JIT may expire and we regenerate in reconcileProvisioning.
	s.debug.Printf("scheduler: %s: generating JIT config", instanceName)
	payload, err := s.registrar.GenerateJITConfig(ctx, target, instanceName)
	if err != nil {
		return fmt.Errorf("generate JIT config: %w", err)
	}

	if s.store != nil {
		labelsJSON := ""
		if len(target.Labels) > 0 {
			b, _ := json.Marshal(target.Labels)
			labelsJSON = string(b)
		}
		if err := s.store.InsertRunner(store.Runner{
			InstanceName: instanceName,
			TargetOwner:  target.Owner,
			TargetRepo:   target.Repo,
			State:        "provisioning",
			JITConfig:    payload.JITConfig,
			Labels:       store.NullString(labelsJSON),
		}); err != nil {
			log.Printf("scheduler: failed to insert runner %s into DB: %v", instanceName, err)
		}
	}

	s.debug.Printf("scheduler: %s: cloning from base image %s", instanceName, s.baseImage)
	if err := s.provisioner.Clone(ctx, s.baseImage, instanceName); err != nil {
		return fmt.Errorf("clone VM: %w", err)
	}

	if s.vmMemoryMB > 0 {
		s.debug.Printf("scheduler: %s: setting memory to %d MB", instanceName, s.vmMemoryMB)
		if err := s.provisioner.SetMemory(ctx, instanceName, s.vmMemoryMB); err != nil {
			return fmt.Errorf("set VM memory: %w", err)
		}
	}

	s.debug.Printf("scheduler: %s: booting", instanceName)
	if err := s.provisioner.Boot(ctx, instanceName, payload); err != nil {
		return fmt.Errorf("boot VM: %w", err)
	}

	s.mu.Lock()
	vm.InstanceName = instanceName
	vm.Target = &target
	vm.AssignedAt = time.Now()
	vm.JITConfig = payload.JITConfig
	s.mu.Unlock()

	s.debug.Printf("scheduler: %s: boot command issued, will confirm via reconcileVMStates on later ticks", instanceName)
	return nil
}

// reconcileVMStates checks Provisioning and Running VMs against ground
// truth: a Provisioning VM that's now alive moves to Running (or Failed on
// timeout); a Running VM whose ephemeral runner process has exited (JIT
// runners self-deregister after one job) moves to Draining, gets torn down,
// and returns to Idle. Idle VMs are never touched here.
func (s *Scheduler) reconcileVMStates(ctx context.Context) {
	s.mu.Lock()
	snapshot := make([]*VM, len(s.vms))
	copy(snapshot, s.vms)
	s.mu.Unlock()

	for _, vm := range snapshot {
		switch vm.State {
		case Provisioning:
			s.reconcileProvisioning(ctx, vm)
		case Running:
			s.reconcileRunning(ctx, vm)
		case Failed:
			s.reconcileFailed(ctx, vm)
		}
	}
}

func (s *Scheduler) reconcileProvisioning(ctx context.Context, vm *VM) {
	running, err := s.provisioner.IsRunning(ctx, vm.InstanceName)
	if err != nil {
		log.Printf("scheduler: IsRunning check failed for %s: %v", vm.InstanceName, err)
		return
	}
	if !running {
		s.debug.Printf("scheduler: %s: tart process not yet up (%s elapsed)", vm.InstanceName, time.Since(vm.AssignedAt))
		s.failIfProvisioningTimedOut(vm)
		return
	}

	// VM is alive. Resolve guest IP if we haven't yet.
	if vm.GuestIP == "" {
		ip, err := s.resolveGuestIP(ctx, vm)
		if err != nil {
			log.Printf("scheduler: failed to resolve guest IP for %s: %v", vm.InstanceName, err)
			s.failIfProvisioningTimedOut(vm)
			return
		}
		s.mu.Lock()
		vm.GuestIP = ip
		s.mu.Unlock()
		s.debug.Printf("scheduler: %s: guest IP resolved to %s", vm.InstanceName, ip)
	}

	// Launch the runner inside the guest if we haven't yet.
	if !vm.RunnerLaunched && vm.GuestIP != "" {
		if err := s.launchRunnerInGuest(ctx, vm); err != nil {
			log.Printf("scheduler: failed to launch runner in %s: %v", vm.InstanceName, err)
			s.failIfProvisioningTimedOut(vm)
			return
		}
		// Runner is launched; GitHub confirmation happens on the next tick.
		return
	}

	// Runner is launched. Check if GitHub shows it online.
	status, err := s.checkRunnerStatus(ctx, vm)
	if err != nil {
		log.Printf("scheduler: runner status check failed for %s: %v", vm.InstanceName, err)
		return
	}
	if status.Found && status.Online {
		s.debug.Printf("scheduler: %s: confirmed running (tart alive, GitHub online)", vm.InstanceName)
		s.mu.Lock()
		vm.State = Running
		s.mu.Unlock()
		if s.store != nil {
			if status.RunnerID > 0 {
				_ = s.store.UpdateGitHubRunnerID(vm.InstanceName, status.RunnerID)
			}
			_ = s.store.UpdateState(vm.InstanceName, "running")
		}
		if s.tailLogs && s.guestRunner != nil {
			go s.tailRunnerLogs(vm)
		}
		return
	}

	// Not online. A deprecated runner connects and then exits on purpose,
	// which looks the same from GitHub's side as a JIT config that expired
	// before the guest used it. Read the guest log before regenerating
	// anything: a new JIT config cannot make GitHub accept the version.
	if vm.RunnerLaunched && vm.GuestIP != "" && s.guestRunner != nil {
		exited, logText, err := s.guestRunner.ReadRunnerExit(ctx, vm.GuestIP)
		if err != nil {
			s.debug.Printf("scheduler: %s: could not read guest runner status: %v", vm.InstanceName, err)
		} else if exited {
			if reason, rejected := runnerVersionRejected(logText); rejected {
				log.Printf("scheduler: %s failed: runner version rejected, not retrying JIT config: %s", vm.InstanceName, reason)
				s.mu.Lock()
				vm.State = Failed
				s.mu.Unlock()
				return
			}
		}
	}

	// Still offline with no version rejection. If enough time passed since
	// launch, the JIT config may have expired.
	if vm.RunnerLaunched && time.Since(vm.RunnerLaunchedAt) > runnerOnlineTimeout {
		s.retryJITConfig(ctx, vm)
		return
	}

	s.debug.Printf("scheduler: %s: tart alive, runner launched, not yet online on GitHub (%s since launch)", vm.InstanceName, time.Since(vm.RunnerLaunchedAt))
	s.failIfProvisioningTimedOut(vm)
}

// resolveGuestIP resolves the VM's IP via tart and waits for SSH to be ready.
func (s *Scheduler) resolveGuestIP(ctx context.Context, vm *VM) (string, error) {
	ip, err := s.provisioner.IP(ctx, vm.InstanceName, 60)
	if err != nil {
		return "", fmt.Errorf("resolve IP: %w", err)
	}
	if s.store != nil {
		_ = s.store.UpdateGuestIP(vm.InstanceName, ip)
	}
	return ip, nil
}

// launchRunnerInGuest checks whether the runner binary is already present,
// downloads it if needed, writes the JIT config, and starts run.sh.
func (s *Scheduler) launchRunnerInGuest(ctx context.Context, vm *VM) error {
	if s.guestRunner == nil {
		return fmt.Errorf("no guest runner provisioner configured")
	}

	ip := vm.GuestIP
	if ip == "" {
		return fmt.Errorf("guest IP not resolved")
	}

	// Check if runner is already installed.
	installed, err := s.guestRunner.IsInstalled(ctx, ip)
	if err != nil {
		return fmt.Errorf("check installed: %w", err)
	}

	if !installed {
		s.debug.Printf("scheduler: %s: runner not installed, downloading version %q", vm.InstanceName, s.runnerVersion)
		if err := s.guestRunner.Install(ctx, ip, s.runnerVersion); err != nil {
			return fmt.Errorf("install runner: %w", err)
		}
	} else {
		// If a version is pinned, check whether the installed version matches.
		if s.runnerVersion != "" {
			ver, err := s.guestRunner.Version(ctx, ip)
			if err != nil {
				s.debug.Printf("scheduler: %s: could not read installed runner version: %v", vm.InstanceName, err)
			} else if ver != s.runnerVersion {
				s.debug.Printf("scheduler: %s: installed runner version %q does not match required %q, reinstalling", vm.InstanceName, ver, s.runnerVersion)
				if err := s.guestRunner.Install(ctx, ip, s.runnerVersion); err != nil {
					return fmt.Errorf("reinstall runner: %w", err)
				}
			}
		}
	}

	// Write JIT config to guest and launch.
	jitPath, err := s.guestRunner.WriteJITConfig(ctx, ip, vm.JITConfig)
	if err != nil {
		return fmt.Errorf("write JIT config: %w", err)
	}
	if err := s.guestRunner.StartRunner(ctx, ip, jitPath); err != nil {
		return fmt.Errorf("start runner: %w", err)
	}

	s.mu.Lock()
	vm.RunnerLaunched = true
	vm.RunnerLaunchedAt = time.Now()
	s.mu.Unlock()
	s.debug.Printf("scheduler: %s: runner launched inside guest", vm.InstanceName)
	return nil
}

// runnerRejectionPhrases are the guest-log lines GitHub's listener writes
// when it connects and then exits because the runner version is refused.
// "cannot receive messages" is the broader form; the deprecated-version
// line contains it, and both mean a new JIT config will not help.
var runnerRejectionPhrases = []string{
	"deprecated and cannot receive messages",
	"cannot receive messages",
}

// runnerVersionRejected reports whether logText shows GitHub refused this
// runner version. The returned reason is the matching log line.
func runnerVersionRejected(logText string) (string, bool) {
	for _, line := range strings.Split(logText, "\n") {
		for _, phrase := range runnerRejectionPhrases {
			if strings.Contains(line, phrase) {
				reason := strings.TrimSpace(line)
				if reason == "" {
					reason = phrase
				}
				return reason, true
			}
		}
	}
	return "", false
}

// retryJITConfig deletes the stale GitHub runner registration, generates a
// fresh JIT config, kills the old guest process, and re-launches run.sh.
// Called when the runner does not come online within runnerOnlineTimeout
// and the guest log does not show a version rejection.
func (s *Scheduler) retryJITConfig(ctx context.Context, vm *VM) {
	s.mu.Lock()
	if vm.RetryCount >= jitRetryMax {
		s.mu.Unlock()
		log.Printf("scheduler: %s: exceeded max JIT retries (%d), marking Failed", vm.InstanceName, jitRetryMax)
		s.mu.Lock()
		vm.State = Failed
		s.mu.Unlock()
		return
	}
	vm.RetryCount++
	retryNum := vm.RetryCount
	s.mu.Unlock()

	log.Printf("scheduler: %s: JIT config likely expired (retry %d/%d), regenerating", vm.InstanceName, retryNum, jitRetryMax)

	// Clean up the stale GitHub registration.
	if s.runnerCleaner != nil && vm.Target != nil {
		if err := s.runnerCleaner.DeleteRunnerByName(ctx, *vm.Target, vm.InstanceName); err != nil {
			log.Printf("scheduler: %s: failed to delete stale runner registration: %v", vm.InstanceName, err)
			// Continue anyway; a stale entry is harmless other than clutter.
		}
	}

	// Kill the old run.sh process inside the guest.
	if s.guestRunner != nil && vm.GuestIP != "" {
		if err := s.guestRunner.KillRunner(ctx, vm.GuestIP); err != nil {
			log.Printf("scheduler: %s: failed to kill old runner process: %v", vm.InstanceName, err)
		}
	}

	// Generate a fresh JIT config.
	if vm.Target == nil {
		log.Printf("scheduler: %s: no target assigned, cannot regenerate JIT", vm.InstanceName)
		s.mu.Lock()
		vm.State = Failed
		s.mu.Unlock()
		return
	}
	payload, err := s.registrar.GenerateJITConfig(ctx, *vm.Target, vm.InstanceName)
	if err != nil {
		log.Printf("scheduler: %s: failed to regenerate JIT config: %v", vm.InstanceName, err)
		s.failIfProvisioningTimedOut(vm)
		return
	}

	s.mu.Lock()
	vm.JITConfig = payload.JITConfig
	vm.RunnerLaunched = false
	vm.RunnerLaunchedAt = time.Time{}
	s.mu.Unlock()

	if s.store != nil {
		_ = s.store.UpdateJITConfig(vm.InstanceName, payload.JITConfig)
		_ = s.store.UpdateState(vm.InstanceName, "provisioning")
	}

	s.debug.Printf("scheduler: %s: fresh JIT config generated, will re-launch on next tick", vm.InstanceName)
}

// tailRunnerLogs opens an SSH session to stream runner diagnostic logs.
// It runs until the SSH connection drops (VM shuts down).
func (s *Scheduler) tailRunnerLogs(vm *VM) {
	if s.guestRunner == nil || vm.GuestIP == "" {
		return
	}
	reader, err := s.guestRunner.TailLogs(context.Background(), vm.GuestIP)
	if err != nil {
		s.debug.Printf("scheduler: %s: failed to start log tail: %v", vm.InstanceName, err)
		return
	}
	defer reader.Close()

	prefix := fmt.Sprintf("[%s] ", vm.InstanceName)
	scanner := bufio.NewScanner(reader)
	for scanner.Scan() {
		fmt.Println(prefix + scanner.Text())
	}
	if err := scanner.Err(); err != nil {
		s.debug.Printf("scheduler: %s: log tail ended: %v", vm.InstanceName, err)
	}
}

// failIfProvisioningTimedOut marks vm Failed once provisioningTimeout has
// elapsed since it was claimed, regardless of which signal (tart, GitHub)
// never came up in time.
func (s *Scheduler) failIfProvisioningTimedOut(vm *VM) {
	if time.Since(vm.AssignedAt) > provisioningTimeout {
		log.Printf("scheduler: %s failed to come up within %s, marking Failed", vm.InstanceName, provisioningTimeout)
		s.mu.Lock()
		vm.State = Failed
		s.mu.Unlock()
	}
}

// checkRunnerStatus reports what GitHub currently sees for a named
// self-hosted runner for vm. If no RunnerStatusChecker is configured,
// it degrades to a "found and online" status so callers that don't
// wire one up keep the prior behavior rather than getting stuck forever.
func (s *Scheduler) checkRunnerStatus(ctx context.Context, vm *VM) (RunnerStatus, error) {
	if s.runnerStatus == nil || vm.Target == nil {
		return RunnerStatus{Found: true, Online: true}, nil
	}
	return s.runnerStatus.RunnerStatus(ctx, *vm.Target, vm.InstanceName)
}

func (s *Scheduler) reconcileRunning(ctx context.Context, vm *VM) {
	running, err := s.provisioner.IsRunning(ctx, vm.InstanceName)
	if err != nil {
		log.Printf("scheduler: IsRunning check failed for %s: %v", vm.InstanceName, err)
		return
	}
	if !running {
		// The ephemeral runner process has exited (job finished, self-deregistered).
		s.mu.Lock()
		vm.State = Draining
		s.mu.Unlock()
		s.drain(ctx, vm)
		return
	}

	status, err := s.checkRunnerStatus(ctx, vm)
	if err != nil {
		log.Printf("scheduler: runner status check failed for %s: %v", vm.InstanceName, err)
		return
	}

	if status.Found && status.Online {
		// Runner is online on GitHub.
		if !vm.GitHubOfflineSince.IsZero() {
			s.debug.Printf("scheduler: %s: runner back online on GitHub", vm.InstanceName)
			s.mu.Lock()
			vm.GitHubOfflineSince = time.Time{}
			s.mu.Unlock()
		}

		if status.Busy {
			// Runner is actively working on a job — clear any idle timer.
			if !vm.RunnerIdleSince.IsZero() {
				s.mu.Lock()
				vm.RunnerIdleSince = time.Time{}
				s.mu.Unlock()
			}
			return
		}

		// Runner is online but idle. Start or continue the idle timer.
		s.mu.Lock()
		if vm.RunnerIdleSince.IsZero() {
			vm.RunnerIdleSince = time.Now()
		}
		idleFor := time.Since(vm.RunnerIdleSince)
		s.mu.Unlock()

		s.debug.Printf("scheduler: %s: tart alive, runner online but idle (%s)", vm.InstanceName, idleFor)
		if idleFor > runnerIdleGrace {
			log.Printf("scheduler: %s runner idle on GitHub for over %s, draining", vm.InstanceName, runnerIdleGrace)
			s.mu.Lock()
			vm.State = Draining
			s.mu.Unlock()
			s.drain(ctx, vm)
		}
		return
	}

	// Runner is offline or missing on GitHub.
	if !vm.RunnerIdleSince.IsZero() {
		s.mu.Lock()
		vm.RunnerIdleSince = time.Time{}
		s.mu.Unlock()
	}

	s.mu.Lock()
	if vm.GitHubOfflineSince.IsZero() {
		vm.GitHubOfflineSince = time.Now()
	}
	offlineFor := time.Since(vm.GitHubOfflineSince)
	s.mu.Unlock()

	s.debug.Printf("scheduler: %s: tart alive but GitHub reports offline/missing (%s)", vm.InstanceName, offlineFor)
	if offlineFor > githubOfflineGrace {
		log.Printf("scheduler: %s reported offline by GitHub for over %s, draining", vm.InstanceName, githubOfflineGrace)
		s.mu.Lock()
		vm.State = Draining
		s.mu.Unlock()
		s.drain(ctx, vm)
	}
}

func (s *Scheduler) reconcileFailed(ctx context.Context, vm *VM) {
	s.drain(ctx, vm)
}

// drain tears down a VM's ephemeral resources and returns its slot to Idle.
func (s *Scheduler) drain(ctx context.Context, vm *VM) {
	if vm.InstanceName != "" {
		if err := s.provisioner.Stop(ctx, vm.InstanceName); err != nil {
			log.Printf("scheduler: stop %s failed: %v", vm.InstanceName, err)
		}
		if err := s.provisioner.Delete(ctx, vm.InstanceName); err != nil {
			log.Printf("scheduler: delete %s failed: %v", vm.InstanceName, err)
		}
		if s.store != nil {
			if err := s.store.SoftDelete(vm.InstanceName); err != nil {
				log.Printf("scheduler: soft delete %s from DB failed: %v", vm.InstanceName, err)
			}
		}
	}

	s.mu.Lock()
	vm.State = Idle
	vm.InstanceName = ""
	vm.Target = nil
	vm.AssignedAt = time.Time{}
	vm.GitHubOfflineSince = time.Time{}
	vm.RunnerIdleSince = time.Time{}
	vm.RetryCount = 0
	vm.RunnerLaunched = false
	vm.RunnerLaunchedAt = time.Time{}
	vm.GuestIP = ""
	vm.JITConfig = ""
	s.mu.Unlock()
}

// updatedAt returns the most recent timestamp for a runner row: updated_at
// takes precedence over created_at, which is used when updated_at is zero.
func updatedAt(r store.Runner) time.Time {
	if r.UpdatedAt.IsZero() {
		return r.CreatedAt
	}
	return r.UpdatedAt
}

// cleanup runs a periodic background job that removes stale DB entries
// whose VMs have disappeared or whose provisioning phase has timed out.
func (s *Scheduler) cleanup(ctx context.Context) error {
	if s.store == nil {
		return nil
	}

	active, err := s.store.ListActive()
	if err != nil {
		return fmt.Errorf("list active runners: %w", err)
	}

	tartVMs, err := s.provisioner.List(ctx)
	if err != nil {
		return fmt.Errorf("list tart VMs: %w", err)
	}
	tartSet := make(map[string]struct{}, len(tartVMs))
	for _, n := range tartVMs {
		tartSet[n] = struct{}{}
	}

	for _, r := range active {
		lastActivity := updatedAt(r)
		if r.State == "provisioning" && time.Since(lastActivity) > provisioningTimeout {
			log.Printf("scheduler: cleanup: provisioning timeout for %s", r.InstanceName)
			s.cleanupRunner(ctx, r)
			continue
		}
		if _, ok := tartSet[r.InstanceName]; !ok {
			log.Printf("scheduler: cleanup: VM %s missing from Tart, removing GitHub runner", r.InstanceName)
			s.cleanupRunner(ctx, r)
			continue
		}
	}

	if n, err := s.store.HardPruneBefore(time.Now().UTC().Add(-7 * 24 * time.Hour)); err != nil {
		return fmt.Errorf("prune old rows: %w", err)
	} else if n > 0 {
		s.debug.Printf("scheduler: cleanup: pruned %d old soft-deleted row(s)", n)
	}

	return nil
}

// cleanupRunner deletes a runner from GitHub and soft-deletes its DB row.
// It tries the API first (using a cached runner ID if available), then
// falls back to an SSH remove command if the VM is still alive.
// Any stuck Tart VM is also force-stopped and deleted.
func (s *Scheduler) cleanupRunner(ctx context.Context, r store.Runner) {
	target := TargetRef{Owner: r.TargetOwner, Repo: r.TargetRepo}

	if s.runnerCleaner != nil {
		err := s.runnerCleaner.DeleteRunnerByName(ctx, target, r.InstanceName)
		if err != nil {
			log.Printf("scheduler: cleanup: API delete failed for %s: %v", r.InstanceName, err)
			if s.guestRunner != nil && r.GuestIPString() != "" {
				if sshErr := s.guestRunner.RemoveRunner(ctx, r.GuestIPString()); sshErr != nil {
					log.Printf("scheduler: cleanup: SSH fallback failed for %s: %v", r.InstanceName, sshErr)
				} else {
					log.Printf("scheduler: cleanup: removed runner %s via SSH", r.InstanceName)
				}
			}
		} else {
			s.debug.Printf("scheduler: cleanup: removed runner %s via API", r.InstanceName)
		}
	}

	if running, _ := s.provisioner.IsRunning(ctx, r.InstanceName); running {
		if err := s.provisioner.Stop(ctx, r.InstanceName); err != nil {
			log.Printf("scheduler: cleanup: stop %s failed: %v", r.InstanceName, err)
		}
		if err := s.provisioner.Delete(ctx, r.InstanceName); err != nil {
			log.Printf("scheduler: cleanup: delete %s failed: %v", r.InstanceName, err)
		}
	}

	if err := s.store.SoftDelete(r.InstanceName); err != nil {
		log.Printf("scheduler: cleanup: soft delete %s failed: %v", r.InstanceName, err)
	}
}

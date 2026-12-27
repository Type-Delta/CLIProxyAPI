package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/MoeForge/moego/regexp"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
)

const (
	resourceSampleInterval = 5 * time.Second
	resourceCommandTimeout = 12 * time.Second
	monitorStartTimeout    = 2 * time.Minute
	monitorRemoveTimeout   = 15 * time.Second
	// The image is an OCI index, so the same pin works on amd64 and arm64.
	monitorImage      = "busybox@sha256:5b0da975d434fb4475a57a353c505122dffbe8b066b7414a3a4391e20bc41028"
	monitorTaskID     = "cpa-resource-monitor"
	monitorMemory     = "32m"
	monitorNamePrefix = "cpa-benchmark-monitor-"
	detailLimit       = 300
)

var (
	homePathPattern = regexp.MustCompile(`(?i)(?:/Users|/home)/[^ \t\r\n:]+`)
	rootPathPattern = regexp.MustCompile(`(?i)/root/[^ \t\r\n:]+`)
	winPathPattern  = regexp.MustCompile(`(?i)[A-Z]:\\Users\\[^ \t\r\n:]+`)
	secretPattern   = regexp.MustCompile(`(?i)(?:sk-|cpa-runner-|cpa-bench-)[A-Za-z0-9._-]{8,}|bearer[ \t]+[A-Za-z0-9._-]{8,}`)
	darwinCPU       = regexp.MustCompile(`(?m)CPU usage:\s*[0-9]+(?:\.[0-9]+)?% user,\s*[0-9]+(?:\.[0-9]+)?% sys,\s*([0-9]+(?:\.[0-9]+)?)% idle`)
)

type cpuTimes struct {
	total uint64
	idle  uint64
}

type resourceRecord struct {
	host   benchmark.ResourcePool
	docker *benchmark.ResourcePool
	tasks  map[string]taskReading
}

type taskReading struct {
	phase  benchmark.TaskPhase
	cpu    float64
	memory int64
}

type resourceToken struct {
	records int
	version uint64
}

// resourceSampler accumulates five-second readings until CPA accepts a poll. The
// executor never waits for Docker: this type only does a short in-memory snapshot.
type resourceSampler struct {
	mu         sync.Mutex
	records    []resourceRecord
	version    uint64
	measureErr string
	tracked    map[string]string
	host       hostResourceSource
	docker     *dockerVMSource
	dockerCLI  string
	workDir    string
}

type hostResourceSource interface {
	sample(context.Context) (benchmark.ResourcePool, bool, error)
}

func newResourceSampler(tools *tools) *resourceSampler {
	sampler := &resourceSampler{
		tracked:   make(map[string]string),
		host:      newHostResourceSource(),
		dockerCLI: tools.dockerCLI,
		workDir:   tools.workDir,
	}
	if tools.dockerVM {
		sampler.docker = &dockerVMSource{docker: tools.dockerCLI, workdir: tools.workDir, name: monitorContainerName(tools.workDir)}
	}
	return sampler
}

// start launches sampling immediately. The returned function stops all commands
// and removes the private monitor container on a normal runner exit.
func (s *resourceSampler) start(ctx context.Context) func() {
	samplingCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.sampleOnce(samplingCtx)
		ticker := time.NewTicker(resourceSampleInterval)
		defer ticker.Stop()
		for {
			select {
			case <-samplingCtx.Done():
				return
			case <-ticker.C:
				s.sampleOnce(samplingCtx)
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			cancel()
			<-done
			s.stopMonitor()
		})
	}
}

func (s *resourceSampler) trackTask(lease string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.tracked[taskID(lease)] = lease
}

func (s *resourceSampler) untrackTask(lease string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tracked, taskID(lease))
}

func (s *resourceSampler) sampleOnce(ctx context.Context) {
	host, hostReady, err := s.host.sample(ctx)
	if err != nil {
		s.recordAttempt(nil, err)
		return
	}
	if !hostReady {
		s.recordAttempt(nil, nil)
		return
	}
	var docker *benchmark.ResourcePool
	if s.docker != nil {
		pool, ready, errDocker := s.docker.sample(ctx)
		if errDocker != nil {
			s.recordAttempt(nil, fmt.Errorf("docker pool: %w", errDocker))
			return
		}
		if !ready {
			s.recordAttempt(nil, nil)
			return
		}
		docker = &pool
	}
	s.mu.Lock()
	active := make(map[string]string, len(s.tracked))
	for id, lease := range s.tracked {
		active[id] = lease
	}
	s.mu.Unlock()
	usage := make(map[string]dockerTaskUsage)
	if len(active) > 0 {
		usage, err = dockerTaskStats(ctx, s.dockerCLI, s.workDir, active)
		if err != nil {
			s.recordAttempt(nil, fmt.Errorf("task containers: %w", err))
			return
		}
	}
	tasks := make(map[string]taskReading, len(active))
	for id, lease := range active {
		read := taskReading{phase: taskPhase(filepath.Join(s.workDir, "runs", id))}
		if used, found := usage[lease]; found {
			read.cpu, read.memory = used.cpu, used.memory
		}
		tasks[lease] = read
	}
	s.recordAttempt(&resourceRecord{host: host, docker: docker, tasks: tasks}, nil)
}

func (s *resourceSampler) recordAttempt(record *resourceRecord, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version++
	if err != nil {
		s.measureErr = cleanDetail(err.Error(), s.workDir)
		return
	}
	s.measureErr = ""
	if record != nil {
		s.records = append(s.records, *record)
	}
}

// snapshot returns the accumulated sample and a token for acknowledging exactly
// the records included in the poll. It never blocks on measurement commands.
func (s *resourceSampler) snapshot() (*benchmark.ResourceSample, string, resourceToken) {
	s.mu.Lock()
	defer s.mu.Unlock()
	token := resourceToken{records: len(s.records), version: s.version}
	return aggregateResources(s.records), s.measureErr, token
}

// acknowledge drops only records that were sent successfully. A sample taken while
// the HTTP request was in flight remains for the next poll.
func (s *resourceSampler) acknowledge(token resourceToken) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if token.records > len(s.records) {
		token.records = len(s.records)
	}
	if token.records > 0 {
		s.records = append([]resourceRecord(nil), s.records[token.records:]...)
	}
	if token.version == s.version {
		s.measureErr = ""
	}
}

func (s *resourceSampler) stopMonitor() {
	if s.docker == nil {
		return
	}
	s.docker.stop()
}

func aggregateResources(records []resourceRecord) *benchmark.ResourceSample {
	if len(records) == 0 {
		return nil
	}
	result := &benchmark.ResourceSample{Tasks: []benchmark.TaskSample{}}
	var hostCPU, hostAvailable float64
	poolSamples := 0
	tasks := make(map[string]*benchmark.TaskSample)
	var taskCPU, taskMemory map[string]float64
	var taskSamples map[string]int
	taskCPU = make(map[string]float64)
	taskMemory = make(map[string]float64)
	taskSamples = make(map[string]int)
	for _, record := range records {
		hostCPU += record.host.CPUPercent
		hostAvailable += float64(record.host.MemoryAvailableMB)
		poolSamples++
		result.Host.CPUs = record.host.CPUs
		result.Host.MemoryTotalMB = record.host.MemoryTotalMB
		if record.docker != nil {
			if result.Docker == nil {
				result.Docker = &benchmark.ResourcePool{}
			}
			result.Docker.CPUPercent += record.docker.CPUPercent
			result.Docker.MemoryAvailableMB += record.docker.MemoryAvailableMB
			result.Docker.CPUs = record.docker.CPUs
			result.Docker.MemoryTotalMB = record.docker.MemoryTotalMB
		}
		for lease, reading := range record.tasks {
			task := tasks[lease]
			if task == nil {
				task = &benchmark.TaskSample{Lease: lease}
				tasks[lease] = task
			}
			task.Phase = reading.phase
			taskCPU[lease] += reading.cpu
			taskMemory[lease] += float64(reading.memory)
			taskSamples[lease]++
			if reading.memory > task.PeakMemoryMB {
				task.PeakMemoryMB = reading.memory
			}
		}
	}
	result.Host.CPUPercent = percent(hostCPU / float64(poolSamples))
	result.Host.MemoryAvailableMB = int64(math.Round(hostAvailable / float64(poolSamples)))
	if result.Docker != nil {
		result.Docker.CPUPercent = percent(result.Docker.CPUPercent / float64(poolSamples))
		result.Docker.MemoryAvailableMB = int64(math.Round(float64(result.Docker.MemoryAvailableMB) / float64(poolSamples)))
	}
	for lease, task := range tasks {
		samples := taskSamples[lease]
		task.CPUPercent = percent(taskCPU[lease] / float64(samples))
		task.MemoryMB = int64(math.Round(taskMemory[lease] / float64(samples)))
		result.Tasks = append(result.Tasks, *task)
	}
	slices.SortFunc(result.Tasks, func(a, b benchmark.TaskSample) int { return strings.Compare(a.Lease, b.Lease) })
	return result
}

func percent(value float64) float64 {
	return math.Round(value*100) / 100
}

type linuxHostSource struct {
	previous cpuTimes
	first    bool
}

func (l *linuxHostSource) sample(ctx context.Context) (benchmark.ResourcePool, bool, error) {
	stat, err := os.ReadFile("/proc/stat")
	if err != nil {
		return benchmark.ResourcePool{}, false, fmt.Errorf("read /proc/stat: %w", err)
	}
	memory, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		return benchmark.ResourcePool{}, false, fmt.Errorf("read /proc/meminfo: %w", err)
	}
	return l.sampleData(ctx, stat, memory)
}

func (l *linuxHostSource) sampleData(ctx context.Context, stat, memory []byte) (benchmark.ResourcePool, bool, error) {
	if err := ctx.Err(); err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	current, cpus, err := parseProcStat(stat)
	if err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	total, available, err := parseProcMemInfo(memory)
	if err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	pool := benchmark.ResourcePool{CPUs: cpus, MemoryTotalMB: total, MemoryAvailableMB: available}
	if !l.first {
		l.previous, l.first = current, true
		return benchmark.ResourcePool{}, false, nil
	}
	pool.CPUPercent = cpuPercent(l.previous, current)
	l.previous = current
	return pool, true, nil
}

type darwinHostSource struct{}

func (d *darwinHostSource) sample(ctx context.Context) (benchmark.ResourcePool, bool, error) {
	top, err := limitedOutput(ctx, resourceCommandTimeout, "top", "-l", "2", "-n", "0", "-s", "1")
	if err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	cpu, err := parseDarwinTop(top)
	if err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	values, err := limitedOutput(ctx, resourceCommandTimeout, "sysctl", "-n", "hw.ncpu", "hw.memsize", "kern.memorystatus_level")
	if err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	cpus, total, available, err := parseDarwinSysctl(values)
	if err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	return benchmark.ResourcePool{CPUPercent: cpu, CPUs: cpus, MemoryTotalMB: total, MemoryAvailableMB: available}, true, nil
}

type unsupportedHostSource struct{}

func (unsupportedHostSource) sample(context.Context) (benchmark.ResourcePool, bool, error) {
	return benchmark.ResourcePool{}, false, fmt.Errorf("resource sampling is unsupported on %s", runtime.GOOS)
}

func newHostResourceSource() hostResourceSource {
	switch runtime.GOOS {
	case "linux":
		return &linuxHostSource{}
	case "darwin":
		return &darwinHostSource{}
	default:
		return unsupportedHostSource{}
	}
}

type dockerVMSource struct {
	docker   string
	workdir  string
	name     string
	previous cpuTimes
	first    bool
	running  bool
}

func (d *dockerVMSource) sample(ctx context.Context) (benchmark.ResourcePool, bool, error) {
	if err := d.ensure(ctx); err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	output, err := limitedOutput(ctx, resourceCommandTimeout, d.docker, "exec", d.name, "cat", "/proc/stat", "/proc/meminfo")
	if err != nil {
		d.running, d.first = false, false
		return benchmark.ResourcePool{}, false, fmt.Errorf("read monitor stats: %w", err)
	}
	return d.sampleData(ctx, output)
}

func (d *dockerVMSource) sampleData(ctx context.Context, output []byte) (benchmark.ResourcePool, bool, error) {
	if err := ctx.Err(); err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	current, cpus, err := parseProcStat(output)
	if err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	total, available, err := parseProcMemInfo(output)
	if err != nil {
		return benchmark.ResourcePool{}, false, err
	}
	pool := benchmark.ResourcePool{CPUs: cpus, MemoryTotalMB: total, MemoryAvailableMB: available}
	if !d.first {
		d.previous, d.first = current, true
		return benchmark.ResourcePool{}, false, nil
	}
	pool.CPUPercent = cpuPercent(d.previous, current)
	d.previous = current
	return pool, true, nil
}

func (d *dockerVMSource) ensure(ctx context.Context) error {
	if d.running {
		return nil
	}
	output, err := limitedOutput(ctx, resourceCommandTimeout, d.docker, "inspect", "--format", "{{.State.Running}}", d.name)
	if err == nil {
		if strings.TrimSpace(string(output)) == "true" {
			d.running = true
			return nil
		}
		_, _ = limitedOutput(ctx, resourceCommandTimeout, d.docker, "rm", "-f", d.name)
	} else if !missingDockerObject(err) {
		return fmt.Errorf("inspect monitor: %w", err)
	}
	_, err = limitedOutput(ctx, monitorStartTimeout, d.docker, "run", "-d", "--rm",
		"--name", d.name,
		"--label", containerLabel+"="+d.workdir,
		"--label", containerLabel+"-task="+monitorTaskID,
		"--network", "none",
		"--memory", monitorMemory,
		"--log-driver", "none",
		monitorImage, "sleep", "2147483647")
	if err != nil {
		return fmt.Errorf("start monitor: %w", err)
	}
	d.running, d.first = true, false
	return nil
}

func (d *dockerVMSource) stop() {
	ctx, cancel := context.WithTimeout(context.Background(), monitorRemoveTimeout)
	defer cancel()
	_, _ = limitedOutput(ctx, monitorRemoveTimeout, d.docker, "rm", "-f", d.name)
	d.running = false
}

func monitorContainerName(workdir string) string {
	sum := sha256.Sum256([]byte(workdir))
	return fmt.Sprintf("%s%x", monitorNamePrefix, sum[:6])
}

func missingDockerObject(err error) bool {
	if err == nil {
		return false
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "no such container") || strings.Contains(message, "no such object")
}

func containersRunInVM(goos, daemonKernel, hostKernel string) bool {
	return goos != "linux" || strings.TrimSpace(daemonKernel) != strings.TrimSpace(hostKernel)
}

func dockerRunsInVM(ctx context.Context, docker string) (bool, error) {
	if runtime.GOOS != "linux" {
		return true, nil
	}
	daemon, err := limitedOutput(ctx, resourceCommandTimeout, docker, "info", "--format", "{{.KernelVersion}}")
	if err != nil {
		return false, err
	}
	host, err := limitedOutput(ctx, resourceCommandTimeout, "uname", "-r")
	if err != nil {
		return false, err
	}
	return containersRunInVM(runtime.GOOS, string(daemon), string(host)), nil
}

func dockerTaskStats(ctx context.Context, docker, workdir string, active map[string]string) (map[string]dockerTaskUsage, error) {
	if len(active) == 0 {
		return map[string]dockerTaskUsage{}, nil
	}
	output, err := limitedOutput(ctx, resourceCommandTimeout, docker, "ps",
		"--filter", "label="+containerLabel+"="+workdir,
		"--format", `{{.ID}}	{{.Label "`+containerLabel+`-task"}}`)
	if err != nil {
		return nil, fmt.Errorf("list containers: %w", err)
	}
	ids := make([]string, 0, len(active))
	leasesByID := make(map[string]string, len(active))
	for _, line := range strings.Split(string(output), "\n") {
		id, task, found := strings.Cut(strings.TrimSpace(line), "\t")
		if !found {
			continue
		}
		if lease, wanted := active[task]; wanted {
			ids = append(ids, id)
			leasesByID[id] = lease
		}
	}
	slices.Sort(ids)
	if len(ids) == 0 {
		return map[string]dockerTaskUsage{}, nil
	}
	arguments := []string{"stats", "--no-stream", "--format", `{{.ID}}	{{.CPUPerc}}	{{.MemUsage}}`}
	arguments = append(arguments, ids...)
	output, err = limitedOutput(ctx, resourceCommandTimeout, docker, arguments...)
	usage, parseErr := parseDockerStats(output, leasesByID)
	if parseErr != nil {
		return nil, parseErr
	}
	if err != nil && !missingDockerObject(err) {
		return nil, err
	}
	return usage, nil
}

type dockerTaskUsage struct {
	cpu    float64
	memory int64
}

func parseDockerStats(output []byte, tasksByID map[string]string) (map[string]dockerTaskUsage, error) {
	usage := make(map[string]dockerTaskUsage)
	for _, line := range strings.Split(string(output), "\n") {
		fields := strings.Split(strings.TrimSpace(line), "\t")
		if len(fields) != 3 {
			continue
		}
		lease, found := tasksByID[strings.TrimSpace(fields[0])]
		if !found {
			continue
		}
		cpu, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(fields[1], "%")), 64)
		if err != nil || cpu < 0 {
			return nil, fmt.Errorf("parse Docker CPU %q: %w", fields[1], err)
		}
		memoryField, _, _ := strings.Cut(fields[2], "/")
		bytes, err := parseDockerBytes(memoryField)
		if err != nil {
			return nil, err
		}
		memory := int64(math.Round(float64(bytes) / (1 << 20)))
		total := usage[lease]
		total.cpu += cpu
		total.memory += memory
		usage[lease] = total
	}
	return usage, nil
}

func parseDockerBytes(value string) (int64, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, errors.New("empty Docker memory value")
	}
	index := 0
	for index < len(value) && (value[index] >= '0' && value[index] <= '9' || value[index] == '.') {
		index++
	}
	number, err := strconv.ParseFloat(value[:index], 64)
	if err != nil || number < 0 {
		return 0, fmt.Errorf("parse Docker memory %q", value)
	}
	unit := strings.TrimSpace(value[index:])
	multiplier := float64(1)
	switch unit {
	case "", "B":
	case "kB":
		multiplier = 1e3
	case "KB":
		multiplier = 1e3
	case "KiB":
		multiplier = 1 << 10
	case "MB":
		multiplier = 1e6
	case "MiB":
		multiplier = 1 << 20
	case "GB":
		multiplier = 1e9
	case "GiB":
		multiplier = 1 << 30
	case "TB":
		multiplier = 1e12
	case "TiB":
		multiplier = 1 << 40
	default:
		return 0, fmt.Errorf("unknown Docker memory unit %q", unit)
	}
	return int64(math.Round(number * multiplier)), nil
}

func parseProcStat(output []byte) (cpuTimes, int, error) {
	var total cpuTimes
	cpus := 0
	for _, line := range strings.Split(string(output), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 || !strings.HasPrefix(fields[0], "cpu") {
			continue
		}
		if fields[0] != "cpu" {
			cpus++
			continue
		}
		if len(fields) < 6 {
			return cpuTimes{}, 0, fmt.Errorf("short /proc/stat CPU line")
		}
		last := min(len(fields), 9)
		for _, field := range fields[1:last] {
			value, err := strconv.ParseUint(field, 10, 64)
			if err != nil {
				return cpuTimes{}, 0, fmt.Errorf("parse /proc/stat: %w", err)
			}
			total.total += value
		}
		idle, _ := strconv.ParseUint(fields[4], 10, 64)
		iowait, _ := strconv.ParseUint(fields[5], 10, 64)
		total.idle = idle + iowait
	}
	if total.total == 0 || cpus == 0 {
		return cpuTimes{}, 0, fmt.Errorf("no CPU totals in /proc/stat")
	}
	return total, cpus, nil
}

func cpuPercent(previous, current cpuTimes) float64 {
	if current.total <= previous.total || current.idle < previous.idle {
		return 0
	}
	deltaTotal := current.total - previous.total
	deltaIdle := current.idle - previous.idle
	return percent(float64(deltaTotal-deltaIdle) * 100 / float64(deltaTotal))
}

func parseProcMemInfo(output []byte) (int64, int64, error) {
	var totalKB, availableKB uint64
	var haveTotal, haveAvailable bool
	for _, line := range strings.Split(string(output), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		switch strings.TrimSuffix(fields[0], ":") {
		case "MemTotal":
			totalKB, _ = strconv.ParseUint(fields[1], 10, 64)
			haveTotal = true
		case "MemAvailable":
			availableKB, _ = strconv.ParseUint(fields[1], 10, 64)
			haveAvailable = true
		}
	}
	if !haveTotal || totalKB == 0 || !haveAvailable {
		return 0, 0, fmt.Errorf("/proc/meminfo has no MemTotal or MemAvailable")
	}
	return int64(math.Round(float64(totalKB) / 1024)), int64(math.Round(float64(availableKB) / 1024)), nil
}

func parseDarwinTop(output []byte) (float64, error) {
	matches := darwinCPU.FindAllStringSubmatch(string(output), -1)
	if len(matches) == 0 {
		return 0, errors.New("top reported no CPU usage")
	}
	idle, err := strconv.ParseFloat(matches[len(matches)-1][1], 64)
	if err != nil {
		return 0, fmt.Errorf("parse top CPU usage: %w", err)
	}
	return percent(math.Max(0, math.Min(100, 100-idle))), nil
}

func parseDarwinSysctl(output []byte) (int, int64, int64, error) {
	lines := strings.Fields(string(output))
	if len(lines) < 3 {
		return 0, 0, 0, errors.New("sysctl returned incomplete memory data")
	}
	cpus, err := strconv.Atoi(lines[0])
	if err != nil || cpus < 1 {
		return 0, 0, 0, fmt.Errorf("parse hw.ncpu %q", lines[0])
	}
	bytes, err := strconv.ParseUint(lines[1], 10, 64)
	if err != nil || bytes == 0 {
		return 0, 0, 0, fmt.Errorf("parse hw.memsize %q", lines[1])
	}
	level, err := strconv.ParseFloat(lines[2], 64)
	if err != nil || level < 0 {
		return 0, 0, 0, fmt.Errorf("parse kern.memorystatus_level %q", lines[2])
	}
	level = math.Min(level, 100)
	total := int64(math.Round(float64(bytes) / (1 << 20)))
	available := int64(math.Round(float64(total) * level / 100))
	return cpus, total, available, nil
}

func taskPhase(directory string) benchmark.TaskPhase {
	if paths, err := filepath.Glob(filepath.Join(directory, "output", "instances", "*", "test", "test_stdout.txt")); err == nil && len(paths) > 0 {
		return benchmark.PhaseGrading
	}
	if paths, err := filepath.Glob(filepath.Join(directory, "output", "instances", "*", "run", "agent_server_pty.log")); err == nil {
		for _, path := range paths {
			if info, errInfo := os.Stat(path); errInfo == nil && info.Size() > 0 {
				return benchmark.PhaseWorking
			}
		}
	}
	return benchmark.PhaseStarting
}

// cleanDetail limits a runner error to one short line and removes machine-specific
// paths and credential-shaped values before it reaches CPA.
func cleanDetail(text string, redactions ...string) string {
	text = strings.Join(strings.Fields(text), " ")
	for _, redaction := range redactions {
		if redaction != "" {
			text = strings.ReplaceAll(text, redaction, "<redacted>")
		}
	}
	text = homePathPattern.ReplaceAllString(text, "<path>")
	text = rootPathPattern.ReplaceAllString(text, "<path>")
	text = winPathPattern.ReplaceAllString(text, "<path>")
	text = secretPattern.ReplaceAllString(text, "<redacted>")
	runes := []rune(text)
	if len(runes) > detailLimit {
		return string(runes[:detailLimit-3]) + "..."
	}
	return text
}

func limitedOutput(ctx context.Context, timeout time.Duration, name string, arguments ...string) ([]byte, error) {
	commandCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	command := exec.CommandContext(commandCtx, name, arguments...)
	output, err := command.CombinedOutput()
	if err != nil {
		if commandCtx.Err() != nil {
			return output, fmt.Errorf("%s stopped after %s: %w", name, timeout, commandCtx.Err())
		}
		return output, fmt.Errorf("%s failed: %w: %.300s", name, err, strings.TrimSpace(string(output)))
	}
	return output, nil
}

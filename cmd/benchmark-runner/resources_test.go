package main

import (
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/router-for-me/CLIProxyAPI/v8/internal/cpauk/benchmark"
)

const (
	recordedProcStat1 = `cpu  100 0 100 700 100 0 0 0 0 0
cpu0 50 0 50 300 50 0 0 0 0 0
cpu1 50 0 50 400 50 0 0 0 0 0
intr 123
`
	recordedProcStat2 = `cpu  150 0 150 700 200 0 0 0 0 0
cpu0 75 0 75 250 50 0 0 0 0 0
cpu1 75 0 75 350 50 0 0 0 0 0
intr 456
`
	recordedMemInfo = `MemTotal:       16384000 kB
MemFree:         2048000 kB
MemAvailable:    8192000 kB
Buffers:          100000 kB
`
	recordedDarwinTop = `Processes: 420 total, 2 running, 418 sleeping, 0 stuck
Load Avg: 2.40, 2.10, 1.90
CPU usage: 8.25% user, 4.50% sys, 87.25% idle
CPU usage: 10.25% user, 5.75% sys, 84.00% idle
`
	recordedSysctl = `12
34359738368
75
`
)

func TestLinuxCPUAndMemoryParsing(t *testing.T) {
	first, cpus, err := parseProcStat([]byte(recordedProcStat1))
	if err != nil || cpus != 2 {
		t.Fatalf("first stat = %+v, cpus=%d, err=%v", first, cpus, err)
	}
	second, _, err := parseProcStat([]byte(recordedProcStat2))
	if err != nil {
		t.Fatal(err)
	}
	if got := cpuPercent(first, second); got != 50 {
		t.Errorf("CPU = %v, want 50", got)
	}
	total, available, err := parseProcMemInfo([]byte(recordedMemInfo))
	if err != nil || total != 16000 || available != 8000 {
		t.Errorf("memory = %d/%d, err=%v", total, available, err)
	}
}

func TestLinuxFirstReadingIsOnlyABaseline(t *testing.T) {
	source := &linuxHostSource{}
	if _, ready, err := source.sampleData(context.Background(), []byte(recordedProcStat1), []byte(recordedMemInfo)); err != nil || ready {
		t.Fatalf("first sample ready=%v, err=%v", ready, err)
	}
	pool, ready, err := source.sampleData(context.Background(), []byte(recordedProcStat2), []byte(recordedMemInfo))
	if err != nil || !ready {
		t.Fatalf("second sample ready=%v, err=%v", ready, err)
	}
	if pool.CPUPercent != 50 || pool.CPUs != 2 || pool.MemoryTotalMB != 16000 || pool.MemoryAvailableMB != 8000 {
		t.Fatalf("pool = %+v", pool)
	}
}

func TestDarwinHostParsing(t *testing.T) {
	cpu, err := parseDarwinTop([]byte(recordedDarwinTop))
	if err != nil || cpu != 16 {
		t.Fatalf("CPU = %v, err=%v", cpu, err)
	}
	cpus, total, available, err := parseDarwinSysctl([]byte(recordedSysctl))
	if err != nil || cpus != 12 || total != 32768 || available != 24576 {
		t.Fatalf("sysctl = cpus=%d total=%d available=%d err=%v", cpus, total, available, err)
	}
}

func TestDockerStatsParsingAndAggregation(t *testing.T) {
	output := []byte("aaaa11112222\t125.50%\t1.5GiB / 16GiB\n" +
		"cccc11112222\t25.00%\t256MiB / 16GiB\n" +
		"bbbb11112222\t0.50%\t125.25kB / 1MB\n")
	usage, err := parseDockerStats(output, map[string]string{
		"aaaa11112222": "set:0:1",
		"cccc11112222": "set:0:1",
		"bbbb11112222": "set:1:2",
	})
	if err != nil {
		t.Fatal(err)
	}
	if got := usage["set:0:1"]; got.cpu != 150.5 || got.memory != 1792 {
		t.Errorf("aggregated usage = %+v", got)
	}
	if got := usage["set:1:2"]; got.cpu != 0.5 || got.memory != 0 {
		t.Errorf("kB usage = %+v", got)
	}
	for value, want := range map[string]int64{
		"448KiB":   458752,
		"1.5GiB":   1610612736,
		"256MiB":   268435456,
		"125.25kB": 125250,
	} {
		got, err := parseDockerBytes(value)
		if err != nil || got != want {
			t.Errorf("%s = %d, %v; want %d", value, got, err, want)
		}
	}
}

func TestResourcesAccumulateAcrossFailedPolls(t *testing.T) {
	sampler := &resourceSampler{records: []resourceRecord{
		hostPoolRecord(20, 100, "set:0:1", benchmark.PhaseStarting, 10, 100),
		hostPoolRecord(40, 200, "set:0:1", benchmark.PhaseWorking, 30, 300),
	}}
	first, resourceErr, token := sampler.snapshot()
	if resourceErr != "" {
		t.Fatal(resourceErr)
	}
	if first.Host.CPUPercent != 30 || first.Host.MemoryAvailableMB != 150 {
		t.Fatalf("first host = %+v", first.Host)
	}
	if task := first.Tasks[0]; task.CPUPercent != 20 || task.MemoryMB != 200 || task.PeakMemoryMB != 300 || task.Phase != benchmark.PhaseWorking {
		t.Fatalf("first task = %+v", task)
	}

	// A failed poll leaves these two records in place. A third sample joins them.
	sampler.records = append(sampler.records, hostPoolRecord(60, 300, "set:0:1", benchmark.PhaseGrading, 50, 200))
	second, _, _ := sampler.snapshot()
	if second.Host.CPUPercent != 40 || second.Host.MemoryAvailableMB != 200 {
		t.Fatalf("accumulated host = %+v", second.Host)
	}
	if task := second.Tasks[0]; task.CPUPercent != 30 || task.MemoryMB != 200 || task.PeakMemoryMB != 300 || task.Phase != benchmark.PhaseGrading {
		t.Fatalf("accumulated task = %+v", task)
	}

	sampler.acknowledge(token)
	third, _, _ := sampler.snapshot()
	if third.Host.CPUPercent != 60 || len(third.Tasks) != 1 || third.Tasks[0].CPUPercent != 50 {
		t.Fatalf("sample taken during poll was lost: %+v", third)
	}
}

func hostPoolRecord(cpu float64, available int64, lease string, phase benchmark.TaskPhase, taskCPU float64, memory int64) resourceRecord {
	return resourceRecord{
		host:  benchmark.ResourcePool{CPUPercent: cpu, CPUs: 8, MemoryTotalMB: 16000, MemoryAvailableMB: available},
		tasks: map[string]taskReading{lease: {phase: phase, cpu: taskCPU, memory: memory}},
	}
}

func TestTaskPhase(t *testing.T) {
	directory := t.TempDir()
	if got := taskPhase(directory); got != benchmark.PhaseStarting {
		t.Fatalf("phase = %q", got)
	}
	runLog := filepath.Join(directory, "output", "instances", "one", "run", "agent_server_pty.log")
	if err := os.MkdirAll(filepath.Dir(runLog), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(runLog, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := taskPhase(directory); got != benchmark.PhaseStarting {
		t.Fatalf("empty agent log phase = %q", got)
	}
	if err := os.WriteFile(runLog, []byte("started\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got := taskPhase(directory); got != benchmark.PhaseWorking {
		t.Fatalf("working phase = %q", got)
	}
	testOutput := filepath.Join(directory, "output", "instances", "one", "test", "test_stdout.txt")
	if err := os.MkdirAll(filepath.Dir(testOutput), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(testOutput, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := taskPhase(directory); got != benchmark.PhaseGrading {
		t.Fatalf("grading phase = %q", got)
	}
}

func TestDetailDropsPathsAndSecrets(t *testing.T) {
	key := "sk-live-very-secret-value"
	detail := cleanDetail("failed in /home/alice/work/run/file.go using "+key+
		" and cpa-runner-0123456789abcdef and /Users/bob/private/file", "/home/alice/work", key)
	for _, forbidden := range []string{"alice", "bob", "sk-live", "cpa-runner-"} {
		if strings.Contains(detail, forbidden) {
			t.Errorf("detail still contains %q: %s", forbidden, detail)
		}
	}
	long := cleanDetail(strings.Repeat("x", 500))
	if len([]rune(long)) > detailLimit {
		t.Errorf("detail has %d runes", len([]rune(long)))
	}
}

func TestDockerPoolDetection(t *testing.T) {
	if containersRunInVM("linux", "6.12.1", "6.12.1") {
		t.Error("native Docker was treated as a VM")
	}
	if !containersRunInVM("linux", "6.12.1-vm", "6.12.1") {
		t.Error("different Docker kernel was not treated as a VM")
	}
	for _, goos := range []string{"darwin", "windows"} {
		if !containersRunInVM(goos, "", "") {
			t.Errorf("%s Docker was not treated as a VM", goos)
		}
	}
}

func TestResourceSamplerDockerIntegration(t *testing.T) {
	if os.Getenv("CPA_BENCHMARK_RESOURCE_INTEGRATION") != "1" {
		t.Skip("set CPA_BENCHMARK_RESOURCE_INTEGRATION=1 to run the Docker integration")
	}
	if runtime.GOOS != "linux" {
		t.Skip("the real sampler check is for native Linux Docker")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker is unavailable")
	}
	workdir := t.TempDir()
	lease := "integration:0:1"
	id := taskID(lease)
	name := fmt.Sprintf("cpa-resource-test-%d", os.Getpid())
	cleanup := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, _ = limitedOutput(ctx, 20*time.Second, docker, "rm", "-f", name)
	}
	cleanup()
	t.Cleanup(cleanup)
	if output, errRun := limitedOutput(context.Background(), 30*time.Second, docker, "run", "-d", "--rm", "--name", name,
		"--label", containerLabel+"="+workdir, "--label", containerLabel+"-task="+id,
		monitorImage, "sh", "-c", "dd if=/dev/zero of=/dev/shm/blob bs=1M count=32 2>/dev/null; while :; do :; done"); errRun != nil {
		t.Fatalf("start container: %v: %s", errRun, output)
	}

	beforeMem, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		t.Fatal(err)
	}
	beforeTotal, beforeAvailable, err := parseProcMemInfo(beforeMem)
	if err != nil {
		t.Fatal(err)
	}
	sampler := newResourceSampler(&tools{workDir: workdir, dockerCLI: docker})
	if sampler.docker != nil {
		t.Fatal("native Linux Docker unexpectedly created a VM pool")
	}
	sampler.trackTask(lease)
	stop := sampler.start(context.Background())
	defer stop()

	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	var sample *benchmark.ResourceSample
	for sample == nil {
		select {
		case <-deadline.C:
			t.Fatal("sampler produced no resource sample")
		case <-ticker.C:
			resource, resourceErr, _ := sampler.snapshot()
			if resourceErr != "" {
				t.Logf("sampler error: %s", resourceErr)
			}
			if resource != nil && len(resource.Tasks) > 0 {
				sample = resource
			}
		}
	}

	direct, err := dockerTaskStats(context.Background(), docker, workdir, map[string]string{id: lease})
	if err != nil {
		t.Fatal(err)
	}
	directUsage, found := direct[lease]
	if !found || directUsage.cpu <= 0 || directUsage.memory <= 0 {
		t.Fatalf("docker stats did not find meaningful container usage: %+v", direct)
	}
	if len(sample.Tasks) != 1 {
		t.Fatalf("tasks = %+v", sample.Tasks)
	}
	got := sample.Tasks[0]
	if got.CPUPercent <= 0 || got.MemoryMB <= 0 {
		t.Errorf("sampled task usage is zero: %+v", got)
	}
	if math.Abs(got.CPUPercent-directUsage.cpu) > 30 {
		t.Errorf("sampled CPU %.2f differs from docker stats %.2f", got.CPUPercent, directUsage.cpu)
	}
	if math.Abs(float64(got.MemoryMB-directUsage.memory)) > 2 {
		t.Errorf("sampled memory %d differs from docker stats %d MB", got.MemoryMB, directUsage.memory)
	}
	afterMem, err := os.ReadFile("/proc/meminfo")
	if err != nil {
		t.Fatal(err)
	}
	afterTotal, afterAvailable, err := parseProcMemInfo(afterMem)
	if err != nil {
		t.Fatal(err)
	}
	if sample.Host.MemoryTotalMB != beforeTotal || beforeTotal != afterTotal {
		t.Errorf("host total = sampled %d, /proc before %d, after %d", sample.Host.MemoryTotalMB, beforeTotal, afterTotal)
	}
	low, high := min(beforeAvailable, afterAvailable)-2048, max(beforeAvailable, afterAvailable)+2048
	if sample.Host.MemoryAvailableMB < low || sample.Host.MemoryAvailableMB > high {
		t.Errorf("sampled available memory %d outside /proc range %d..%d", sample.Host.MemoryAvailableMB, low, high)
	}
	if sample.Host.CPUPercent < 0 || sample.Host.CPUPercent > 100 {
		t.Errorf("host CPU = %.2f", sample.Host.CPUPercent)
	}
	if sample.Docker != nil {
		t.Errorf("native Linux reported a Docker pool: %+v", sample.Docker)
	}
	t.Logf("host=%.2f%% %d/%dMB task=%.2f%% %dMB dockerStats=%.2f%% %dMB",
		sample.Host.CPUPercent, sample.Host.MemoryAvailableMB, sample.Host.MemoryTotalMB,
		got.CPUPercent, got.MemoryMB, directUsage.cpu, directUsage.memory)
}

func TestDockerMonitorLifecycleIntegration(t *testing.T) {
	if os.Getenv("CPA_BENCHMARK_RESOURCE_INTEGRATION") != "1" {
		t.Skip("set CPA_BENCHMARK_RESOURCE_INTEGRATION=1 to run the Docker integration")
	}
	if runtime.GOOS != "linux" {
		t.Skip("the real sampler check is for native Linux Docker")
	}
	docker, err := exec.LookPath("docker")
	if err != nil {
		t.Skip("docker is unavailable")
	}
	workdir := t.TempDir()
	name := monitorContainerName(workdir)
	cleanup := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_, _ = limitedOutput(ctx, 20*time.Second, docker, "rm", "-f", name)
	}
	cleanup()
	t.Cleanup(cleanup)
	monitor := &dockerVMSource{docker: docker, workdir: workdir, name: name}
	first, ready, err := monitor.sample(context.Background())
	if err != nil || ready {
		t.Fatalf("first monitor sample ready=%v pool=%+v err=%v", ready, first, err)
	}
	containerID := monitorID(t, docker, name)
	second, ready, err := monitor.sample(context.Background())
	if err != nil || !ready {
		t.Fatalf("second monitor sample ready=%v pool=%+v err=%v", ready, second, err)
	}
	if second.MemoryTotalMB <= 0 || second.CPUs <= 0 {
		t.Fatalf("monitor pool = %+v", second)
	}
	if monitorID(t, docker, name) != containerID {
		t.Fatal("monitor was started twice")
	}
	if output, errKill := limitedOutput(context.Background(), 20*time.Second, docker, "kill", name); errKill != nil {
		t.Fatalf("kill monitor: %v: %s", errKill, output)
	}
	if _, _, err = monitor.sample(context.Background()); err == nil {
		t.Fatal("sampling a dead monitor did not report the failure")
	}
	if _, ready, err = monitor.sample(context.Background()); err != nil || ready {
		t.Fatalf("recreated monitor baseline ready=%v err=%v", ready, err)
	}
	recreatedID := monitorID(t, docker, name)
	if recreatedID == containerID {
		t.Fatal("monitor was not recreated")
	}
	if _, ready, err = monitor.sample(context.Background()); err != nil || !ready {
		t.Fatalf("recreated monitor pool ready=%v err=%v", ready, err)
	}
	monitor.stop()
	if _, err = limitedOutput(context.Background(), 5*time.Second, docker, "inspect", name); err == nil {
		t.Fatal("monitor container was not removed on normal exit")
	}
}

func monitorID(t *testing.T, docker, name string) string {
	t.Helper()
	output, err := limitedOutput(context.Background(), 10*time.Second, docker, "inspect", "--format", "{{.Id}}", name)
	if err != nil {
		t.Fatalf("inspect monitor: %v: %s", err, output)
	}
	return strings.TrimSpace(string(output))
}

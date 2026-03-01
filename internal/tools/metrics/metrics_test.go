package metrics

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// setupFakeProc creates a fake /proc directory with stat, meminfo, loadavg, cpuinfo.
func setupFakeProc(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()

	stat := `cpu  12345 678 9012 345678 0 0 0 0 0 0
cpu0 6000 300 4500 170000 0 0 0 0 0 0
cpu1 6345 378 4512 175678 0 0 0 0 0 0
`
	meminfo := `MemTotal:       16384000 kB
MemFree:         2048000 kB
MemAvailable:    8192000 kB
Buffers:          512000 kB
Cached:          4096000 kB
SwapTotal:       4194304 kB
SwapFree:        4194304 kB
`
	loadavg := "1.23 0.98 0.76 3/512 12345\n"

	cpuinfo := `processor	: 0
model name	: Test CPU @ 3.0GHz
cpu MHz		: 3000.000

processor	: 1
model name	: Test CPU @ 3.0GHz
cpu MHz		: 3000.000
`

	os.WriteFile(filepath.Join(dir, "stat"), []byte(stat), 0o644)
	os.WriteFile(filepath.Join(dir, "meminfo"), []byte(meminfo), 0o644)
	os.WriteFile(filepath.Join(dir, "loadavg"), []byte(loadavg), 0o644)
	os.WriteFile(filepath.Join(dir, "cpuinfo"), []byte(cpuinfo), 0o644)

	return dir
}

func TestName(t *testing.T) {
	r := New()
	if r.Name() != "metrics" {
		t.Fatalf("expected 'metrics', got %q", r.Name())
	}
}

func TestReadCPU(t *testing.T) {
	proc := setupFakeProc(t)
	r := NewWithPaths(proc, "/")

	input, _ := json.Marshal(Input{Metric: "cpu"})
	raw, err := r.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)

	if out.CPU == nil {
		t.Fatal("expected CPU info")
	}
	if out.CPU.User != 12345 {
		t.Fatalf("expected user=12345, got %d", out.CPU.User)
	}
	if out.CPU.System != 9012 {
		t.Fatalf("expected system=9012, got %d", out.CPU.System)
	}
	if out.CPU.UsagePct <= 0 {
		t.Fatal("expected positive usage percentage")
	}
	if out.CPU.ModelName != "Test CPU @ 3.0GHz" {
		t.Fatalf("expected model name, got %q", out.CPU.ModelName)
	}
}

func TestReadMemory(t *testing.T) {
	proc := setupFakeProc(t)
	r := NewWithPaths(proc, "/")

	input, _ := json.Marshal(Input{Metric: "memory"})
	raw, err := r.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)

	if out.Memory == nil {
		t.Fatal("expected memory info")
	}
	if out.Memory.TotalKB != 16384000 {
		t.Fatalf("expected total=16384000, got %d", out.Memory.TotalKB)
	}
	if out.Memory.AvailableKB != 8192000 {
		t.Fatalf("expected available=8192000, got %d", out.Memory.AvailableKB)
	}
	if out.Memory.UsedKB != 16384000-8192000 {
		t.Fatalf("expected used=%d, got %d", 16384000-8192000, out.Memory.UsedKB)
	}
	if out.Memory.UsagePct < 49 || out.Memory.UsagePct > 51 {
		t.Fatalf("expected ~50%% usage, got %.1f%%", out.Memory.UsagePct)
	}
}

func TestReadLoad(t *testing.T) {
	proc := setupFakeProc(t)
	r := NewWithPaths(proc, "/")

	input, _ := json.Marshal(Input{Metric: "load"})
	raw, err := r.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)

	if out.Load == nil {
		t.Fatal("expected load info")
	}
	if out.Load.Load1 != 1.23 {
		t.Fatalf("expected load1=1.23, got %f", out.Load.Load1)
	}
	if out.Load.Load5 != 0.98 {
		t.Fatalf("expected load5=0.98, got %f", out.Load.Load5)
	}
}

func TestReadDisk(t *testing.T) {
	r := New() // Uses real "/" for Statfs.

	input, _ := json.Marshal(Input{Metric: "disk"})
	raw, err := r.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)

	if out.Disk == nil {
		t.Fatal("expected disk info")
	}
	if out.Disk.TotalBytes == 0 {
		t.Fatal("expected non-zero total bytes")
	}
	if out.Disk.Path != "/" {
		t.Fatalf("expected path '/', got %q", out.Disk.Path)
	}
}

func TestReadAll(t *testing.T) {
	proc := setupFakeProc(t)
	r := NewWithPaths(proc, "/")

	input, _ := json.Marshal(Input{Metric: "all"})
	raw, err := r.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)

	if out.CPU == nil || out.Memory == nil || out.Disk == nil || out.Load == nil || out.GoInfo == nil {
		t.Fatal("expected all metric sections to be present")
	}
	if out.GoInfo.NumCPU <= 0 {
		t.Fatal("expected positive NumCPU")
	}
}

func TestUnknownMetric(t *testing.T) {
	r := New()
	input, _ := json.Marshal(Input{Metric: "network"})
	_, err := r.Execute(context.Background(), input)
	if err == nil {
		t.Fatal("expected error for unknown metric")
	}
	if !strings.Contains(err.Error(), "unknown metric") {
		t.Fatalf("expected unknown metric error, got: %v", err)
	}
}

func TestInvalidJSON(t *testing.T) {
	r := New()
	_, err := r.Execute(context.Background(), []byte("{bad"))
	if err == nil {
		t.Fatal("expected error for invalid JSON")
	}
}

func TestDefaultAll(t *testing.T) {
	proc := setupFakeProc(t)
	r := NewWithPaths(proc, "/")

	// Empty metric should default to "all".
	input, _ := json.Marshal(Input{Metric: ""})
	raw, err := r.Execute(context.Background(), input)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var out Output
	json.Unmarshal(raw, &out)

	if out.CPU == nil {
		t.Fatal("expected CPU in default 'all' response")
	}
}

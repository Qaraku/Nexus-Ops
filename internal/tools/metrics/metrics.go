// Package metrics implements the MetricsReader tool, which reads
// live system metrics (CPU, memory, disk, load average) from the
// Linux /proc filesystem and Go's stdlib os package.
package metrics

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// Input is the JSON schema the agent sends to the MetricsReader.
type Input struct {
	// Metric selects which metric to read.
	// Supported: "cpu", "memory", "disk", "load", "all".
	Metric string `json:"metric"`
}

// Output is the aggregated metrics result.
type Output struct {
	CPU    *CPUInfo    `json:"cpu,omitempty"`
	Memory *MemInfo    `json:"memory,omitempty"`
	Disk   *DiskInfo   `json:"disk,omitempty"`
	Load   *LoadInfo   `json:"load,omitempty"`
	GoInfo *GoRuntime  `json:"go_runtime,omitempty"`
}

// CPUInfo holds CPU information parsed from /proc/stat.
type CPUInfo struct {
	NumCPUs   int     `json:"num_cpus"`
	ModelName string  `json:"model_name,omitempty"`
	UsageDesc string  `json:"usage_desc"` // Human-readable summary from /proc/stat.
	User      uint64  `json:"user"`
	System    uint64  `json:"system"`
	Idle      uint64  `json:"idle"`
	Total     uint64  `json:"total"`
	UsagePct  float64 `json:"usage_pct"` // (total - idle) / total * 100
}

// MemInfo holds memory metrics from /proc/meminfo.
type MemInfo struct {
	TotalKB     uint64  `json:"total_kb"`
	AvailableKB uint64  `json:"available_kb"`
	UsedKB      uint64  `json:"used_kb"`
	UsagePct    float64 `json:"usage_pct"`
	Buffers     uint64  `json:"buffers_kb"`
	Cached      uint64  `json:"cached_kb"`
}

// DiskInfo holds filesystem usage from syscall Statfs.
type DiskInfo struct {
	Path       string  `json:"path"`
	TotalBytes uint64  `json:"total_bytes"`
	FreeBytes  uint64  `json:"free_bytes"`
	UsedBytes  uint64  `json:"used_bytes"`
	UsagePct   float64 `json:"usage_pct"`
}

// LoadInfo holds load averages from /proc/loadavg.
type LoadInfo struct {
	Load1  float64 `json:"load1"`
	Load5  float64 `json:"load5"`
	Load15 float64 `json:"load15"`
}

// GoRuntime holds Go runtime metrics.
type GoRuntime struct {
	NumGoroutine int    `json:"num_goroutine"`
	NumCPU       int    `json:"num_cpu"`
	GOOS         string `json:"goos"`
	GOARCH       string `json:"goarch"`
	HeapAllocMB  uint64 `json:"heap_alloc_mb"`
}

// Reader reads live system metrics from the OS.
type Reader struct {
	procPath string // Root path for /proc (allows test injection).
	diskPath string // Filesystem path for disk usage check.
}

// New creates a MetricsReader. Defaults to /proc for Linux systems.
func New() *Reader {
	return &Reader{procPath: "/proc", diskPath: "/"}
}

// NewWithPaths creates a MetricsReader with configurable paths (for testing).
func NewWithPaths(procPath, diskPath string) *Reader {
	return &Reader{procPath: procPath, diskPath: diskPath}
}

// Name implements tools.Tool.
func (r *Reader) Name() string { return "metrics" }

// Description implements tools.Tool.
func (r *Reader) Description() string {
	return "Reads live system metrics (CPU, memory, disk, load) from the OS"
}

// Execute implements tools.Tool.
func (r *Reader) Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	var in Input
	if err := json.Unmarshal(input, &in); err != nil {
		return nil, fmt.Errorf("metrics: invalid input: %w", err)
	}

	metric := strings.ToLower(strings.TrimSpace(in.Metric))
	if metric == "" {
		metric = "all"
	}

	out := &Output{}
	var err error

	switch metric {
	case "cpu":
		out.CPU, err = r.readCPU()
	case "memory":
		out.Memory, err = r.readMemory()
	case "disk":
		out.Disk, err = r.readDisk()
	case "load":
		out.Load, err = r.readLoad()
	case "all":
		out.CPU, _ = r.readCPU()
		out.Memory, _ = r.readMemory()
		out.Disk, _ = r.readDisk()
		out.Load, _ = r.readLoad()
		out.GoInfo = r.readGoRuntime()
	default:
		return nil, fmt.Errorf("metrics: unknown metric %q (supported: cpu, memory, disk, load, all)", metric)
	}

	if err != nil {
		return nil, fmt.Errorf("metrics: %w", err)
	}

	result, _ := json.Marshal(out)
	return result, nil
}

// readCPU parses /proc/stat for aggregate CPU counters.
func (r *Reader) readCPU() (*CPUInfo, error) {
	data, err := os.ReadFile(r.procPath + "/stat")
	if err != nil {
		return nil, fmt.Errorf("read cpu: %w", err)
	}

	scanner := bufio.NewScanner(strings.NewReader(string(data)))
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "cpu ") {
			continue
		}

		fields := strings.Fields(line)
		if len(fields) < 5 {
			return nil, fmt.Errorf("unexpected /proc/stat format")
		}

		user, _ := strconv.ParseUint(fields[1], 10, 64)
		nice, _ := strconv.ParseUint(fields[2], 10, 64)
		system, _ := strconv.ParseUint(fields[3], 10, 64)
		idle, _ := strconv.ParseUint(fields[4], 10, 64)

		total := user + nice + system + idle
		var usagePct float64
		if total > 0 {
			usagePct = float64(total-idle) / float64(total) * 100
		}

		info := &CPUInfo{
			NumCPUs:   runtime.NumCPU(),
			User:      user,
			System:    system,
			Idle:      idle,
			Total:     total,
			UsagePct:  usagePct,
			UsageDesc: fmt.Sprintf("%.1f%% used (%d CPUs)", usagePct, runtime.NumCPU()),
		}

		// Try to read model name from /proc/cpuinfo.
		info.ModelName = r.readCPUModel()

		return info, nil
	}

	return nil, fmt.Errorf("/proc/stat: cpu line not found")
}

// readCPUModel extracts the first "model name" from /proc/cpuinfo.
func (r *Reader) readCPUModel() string {
	data, err := os.ReadFile(r.procPath + "/cpuinfo")
	if err != nil {
		return ""
	}
	scanner := bufio.NewScanner(strings.NewReader(string(data)))
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "model name") {
			parts := strings.SplitN(line, ":", 2)
			if len(parts) == 2 {
				return strings.TrimSpace(parts[1])
			}
		}
	}
	return ""
}

// readMemory parses /proc/meminfo.
func (r *Reader) readMemory() (*MemInfo, error) {
	data, err := os.ReadFile(r.procPath + "/meminfo")
	if err != nil {
		return nil, fmt.Errorf("read memory: %w", err)
	}

	info := &MemInfo{}
	scanner := bufio.NewScanner(strings.NewReader(string(data)))
	for scanner.Scan() {
		line := scanner.Text()
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}

		val, _ := strconv.ParseUint(fields[1], 10, 64)
		switch fields[0] {
		case "MemTotal:":
			info.TotalKB = val
		case "MemAvailable:":
			info.AvailableKB = val
		case "Buffers:":
			info.Buffers = val
		case "Cached:":
			info.Cached = val
		}
	}

	info.UsedKB = info.TotalKB - info.AvailableKB
	if info.TotalKB > 0 {
		info.UsagePct = float64(info.UsedKB) / float64(info.TotalKB) * 100
	}

	return info, nil
}

// readDisk uses Statfs to get filesystem usage for the configured path.
func (r *Reader) readDisk() (*DiskInfo, error) {
	var stat unix.Statfs_t
	if err := unix.Statfs(r.diskPath, &stat); err != nil {
		return nil, fmt.Errorf("read disk: %w", err)
	}

	total := stat.Blocks * uint64(stat.Bsize)
	free := stat.Bavail * uint64(stat.Bsize)
	used := total - free

	var usagePct float64
	if total > 0 {
		usagePct = float64(used) / float64(total) * 100
	}

	return &DiskInfo{
		Path:       r.diskPath,
		TotalBytes: total,
		FreeBytes:  free,
		UsedBytes:  used,
		UsagePct:   usagePct,
	}, nil
}

// readLoad parses /proc/loadavg.
func (r *Reader) readLoad() (*LoadInfo, error) {
	data, err := os.ReadFile(r.procPath + "/loadavg")
	if err != nil {
		return nil, fmt.Errorf("read load: %w", err)
	}

	fields := strings.Fields(string(data))
	if len(fields) < 3 {
		return nil, fmt.Errorf("unexpected /proc/loadavg format")
	}

	load1, _ := strconv.ParseFloat(fields[0], 64)
	load5, _ := strconv.ParseFloat(fields[1], 64)
	load15, _ := strconv.ParseFloat(fields[2], 64)

	return &LoadInfo{
		Load1:  load1,
		Load5:  load5,
		Load15: load15,
	}, nil
}

// readGoRuntime collects Go runtime stats.
func (r *Reader) readGoRuntime() *GoRuntime {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)

	return &GoRuntime{
		NumGoroutine: runtime.NumGoroutine(),
		NumCPU:       runtime.NumCPU(),
		GOOS:         runtime.GOOS,
		GOARCH:       runtime.GOARCH,
		HeapAllocMB:  m.HeapAlloc / (1024 * 1024),
	}
}

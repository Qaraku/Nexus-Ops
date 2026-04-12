// Package metrics 实现系统指标读取工具。
// 该工具从 Linux 的 /proc 文件系统与 Go 运行时读取
// CPU、内存、磁盘、负载等实时指标。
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

	"github.com/nexus-ops/nexus-ops/internal/tools"
	"golang.org/x/sys/unix"
)

// Input 是 metrics 工具的 JSON 输入结构。
type Input struct {
	// Metric 指定读取哪类指标。
	// 支持值："cpu"、"memory"、"disk"、"load"、"all"。
	Metric string `json:"metric"`
}

// Output 是聚合后的指标输出结构。
type Output struct {
	CPU    *CPUInfo   `json:"cpu,omitempty"`
	Memory *MemInfo   `json:"memory,omitempty"`
	Disk   *DiskInfo  `json:"disk,omitempty"`
	Load   *LoadInfo  `json:"load,omitempty"`
	GoInfo *GoRuntime `json:"go_runtime,omitempty"`
}

// CPUInfo 表示从 /proc/stat 解析出的 CPU 信息。
type CPUInfo struct {
	NumCPUs   int     `json:"num_cpus"`
	ModelName string  `json:"model_name,omitempty"`
	UsageDesc string  `json:"usage_desc"` // 便于展示的人类可读摘要。
	User      uint64  `json:"user"`
	System    uint64  `json:"system"`
	Idle      uint64  `json:"idle"`
	Total     uint64  `json:"total"`
	UsagePct  float64 `json:"usage_pct"` // (total - idle) / total * 100
}

// MemInfo 表示从 /proc/meminfo 读取的内存指标。
type MemInfo struct {
	TotalKB     uint64  `json:"total_kb"`
	AvailableKB uint64  `json:"available_kb"`
	UsedKB      uint64  `json:"used_kb"`
	UsagePct    float64 `json:"usage_pct"`
	Buffers     uint64  `json:"buffers_kb"`
	Cached      uint64  `json:"cached_kb"`
}

// DiskInfo 表示通过 Statfs 获取的文件系统占用情况。
type DiskInfo struct {
	Path       string  `json:"path"`
	TotalBytes uint64  `json:"total_bytes"`
	FreeBytes  uint64  `json:"free_bytes"`
	UsedBytes  uint64  `json:"used_bytes"`
	UsagePct   float64 `json:"usage_pct"`
}

// LoadInfo 表示 /proc/loadavg 提供的负载均值。
type LoadInfo struct {
	Load1  float64 `json:"load1"`
	Load5  float64 `json:"load5"`
	Load15 float64 `json:"load15"`
}

// GoRuntime 表示 Go 运行时相关指标。
type GoRuntime struct {
	NumGoroutine int    `json:"num_goroutine"`
	NumCPU       int    `json:"num_cpu"`
	GOOS         string `json:"goos"`
	GOARCH       string `json:"goarch"`
	HeapAllocMB  uint64 `json:"heap_alloc_mb"`
}

// Reader 负责从系统读取实时指标。
type Reader struct {
	procPath string // /proc 根路径（便于测试注入）。
	diskPath string // 磁盘占用检测目标路径。
}

// 编译期接口断言：确保 Reader 实现了 tools.Tool。
var _ tools.Tool = (*Reader)(nil)

// New 创建 Reader，默认读取 Linux 系统的 /proc 与根分区。
func New() *Reader {
	return &Reader{procPath: "/proc", diskPath: "/"}
}

// NewWithPaths 创建可配置路径的 Reader，主要用于测试。
func NewWithPaths(procPath, diskPath string) *Reader {
	return &Reader{procPath: procPath, diskPath: diskPath}
}

// Name 返回工具名。
func (r *Reader) Name() string { return "metrics" }

// Description 返回工具描述。
func (r *Reader) Description() string {
	return "Reads live system metrics (CPU, memory, disk, load) from the OS"
}

// Execute 执行指标读取。
// 单指标模式返回对应字段；all 模式尽量采集全部可得指标。
func (r *Reader) Execute(ctx context.Context, input json.RawMessage) (json.RawMessage, error) {
	_ = ctx // 当前读取逻辑主要是本地文件访问，暂不使用 ctx 取消。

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
		// all 模式下单项失败不阻断整体返回，优先给出部分可用数据。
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

// readCPU 从 /proc/stat 读取聚合 CPU 计数。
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

		// 补充读取 CPU 型号信息（若可用）。
		info.ModelName = r.readCPUModel()

		return info, nil
	}

	return nil, fmt.Errorf("/proc/stat: cpu line not found")
}

// readCPUModel 从 /proc/cpuinfo 提取首个 model name。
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

// readMemory 解析 /proc/meminfo。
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

// readDisk 使用 Statfs 获取指定路径所在文件系统占用。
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

// readLoad 解析 /proc/loadavg。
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

// readGoRuntime 采集 Go 运行时指标。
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

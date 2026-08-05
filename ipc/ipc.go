package ipc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	startTime            = time.Now()
	totalEvaluations     uint64
	totalFired           uint64
	totalOK              uint64
	totalErrors          uint64
	totalDruidQueries    uint64
	activeWorkers        int64
	peakWorkers          int64
	currentCyclePeak     int64
	lastEvaluationLock   sync.RWMutex
	lastEvaluationTime   string
	nodeIDLock           sync.RWMutex
	nodeID               string
	clusterNodes         int
	workerLimit          int
	lastCycleLock        sync.RWMutex
	lastCycleTime        string
	lastCycleDurationSec float64
	lastCycleAlarms      int
	lastCyclePeakWorkers int
	druidHealthLock      sync.RWMutex
	druidHealthy         bool = true
	druidStatusMessage   string = "healthy"
)

type SystemStats struct {
	Version              string  `json:"version"`
	NodeID               string  `json:"node_id"`
	ClusterNodes         int     `json:"cluster_nodes"`
	UptimeSec            float64 `json:"uptime_sec"`
	StartTime            string  `json:"start_time"`
	WorkersInUse         int     `json:"workers_in_use"`
	PeakWorkersInUse     int     `json:"peak_workers_in_use"`
	WorkerLimit          int     `json:"worker_limit"`
	TotalEvaluations     uint64  `json:"total_evaluations"`
	TotalFired           uint64  `json:"total_fired"`
	TotalOK              uint64  `json:"total_ok"`
	TotalErrors          uint64  `json:"total_errors"`
	TotalDruidQueries    uint64  `json:"total_druid_queries"`
	LastEvaluationTime   string  `json:"last_evaluation_time,omitempty"`
	LastCycleDurationSec float64 `json:"last_cycle_duration_sec"`
	LastCycleTime        string  `json:"last_cycle_time,omitempty"`
	LastCycleAlarms      int     `json:"last_cycle_alarms"`
	LastCyclePeakWorkers int     `json:"last_cycle_peak_workers"`
	DruidHealthy         bool    `json:"druid_healthy"`
	DruidStatusMessage   string  `json:"druid_status_message,omitempty"`
}

func RecordEvaluation(fired bool, err error) {
	atomic.AddUint64(&totalEvaluations, 1)
	if err != nil {
		atomic.AddUint64(&totalErrors, 1)
	} else if fired {
		atomic.AddUint64(&totalFired, 1)
	} else {
		atomic.AddUint64(&totalOK, 1)
	}

	lastEvaluationLock.Lock()
	lastEvaluationTime = time.Now().Format(time.RFC3339)
	lastEvaluationLock.Unlock()
}

func StartCycle() {
	active := atomic.LoadInt64(&activeWorkers)
	if active < 0 {
		active = 0
	}
	atomic.StoreInt64(&currentCyclePeak, active)
}

func RecordCycle(duration time.Duration, alarmCount int) {
	cPeak := int(atomic.LoadInt64(&currentCyclePeak))

	lastCycleLock.Lock()
	lastCycleTime = time.Now().Format(time.RFC3339)
	lastCycleDurationSec = duration.Seconds()
	lastCycleAlarms = alarmCount
	lastCyclePeakWorkers = cPeak
	lastCycleLock.Unlock()
}

func RecordDruidQuery() {
	atomic.AddUint64(&totalDruidQueries, 1)
}

func IncrActiveWorkers() {
	curr := atomic.AddInt64(&activeWorkers, 1)

	for {
		peak := atomic.LoadInt64(&peakWorkers)
		if curr <= peak {
			break
		}
		if atomic.CompareAndSwapInt64(&peakWorkers, peak, curr) {
			break
		}
	}

	for {
		cPeak := atomic.LoadInt64(&currentCyclePeak)
		if curr <= cPeak {
			break
		}
		if atomic.CompareAndSwapInt64(&currentCyclePeak, cPeak, curr) {
			break
		}
	}
}

func DecrActiveWorkers() {
	atomic.AddInt64(&activeWorkers, -1)
}

func SetWorkerLimit(limit int) {
	nodeIDLock.Lock()
	workerLimit = limit
	nodeIDLock.Unlock()
}

func SetClusterInfo(id string, nodes int) {
	nodeIDLock.Lock()
	nodeID = id
	clusterNodes = nodes
	nodeIDLock.Unlock()
}

func SetDruidHealth(healthy bool, message string) {
	druidHealthLock.Lock()
	druidHealthy = healthy
	druidStatusMessage = message
	druidHealthLock.Unlock()
}

func GetStats(version string) SystemStats {
	lastEvaluationLock.RLock()
	lastEval := lastEvaluationTime
	lastEvaluationLock.RUnlock()

	nodeIDLock.RLock()
	nid := nodeID
	cnodes := clusterNodes
	wlimit := workerLimit
	nodeIDLock.RUnlock()

	lastCycleLock.RLock()
	cTime := lastCycleTime
	cDur := lastCycleDurationSec
	cAlarms := lastCycleAlarms
	cPeakWorkers := lastCyclePeakWorkers
	lastCycleLock.RUnlock()

	druidHealthLock.RLock()
	dh := druidHealthy
	dm := druidStatusMessage
	druidHealthLock.RUnlock()

	workersInUse := atomic.LoadInt64(&activeWorkers)
	if workersInUse < 0 {
		workersInUse = 0
	}
	peakInUse := atomic.LoadInt64(&peakWorkers)
	if peakInUse < workersInUse {
		peakInUse = workersInUse
	}

	return SystemStats{
		Version:              version,
		NodeID:               nid,
		ClusterNodes:         cnodes,
		UptimeSec:            time.Since(startTime).Seconds(),
		StartTime:            startTime.Format(time.RFC3339),
		WorkersInUse:         int(workersInUse),
		PeakWorkersInUse:     int(peakInUse),
		WorkerLimit:          wlimit,
		TotalEvaluations:     atomic.LoadUint64(&totalEvaluations),
		TotalFired:           atomic.LoadUint64(&totalFired),
		TotalOK:              atomic.LoadUint64(&totalOK),
		TotalErrors:          atomic.LoadUint64(&totalErrors),
		TotalDruidQueries:    atomic.LoadUint64(&totalDruidQueries),
		LastEvaluationTime:   lastEval,
		LastCycleDurationSec: cDur,
		LastCycleTime:        cTime,
		LastCycleAlarms:      cAlarms,
		LastCyclePeakWorkers: cPeakWorkers,
		DruidHealthy:         dh,
		DruidStatusMessage:   dm,
	}
}

func ResetStats() {
	atomic.StoreUint64(&totalEvaluations, 0)
	atomic.StoreUint64(&totalFired, 0)
	atomic.StoreUint64(&totalOK, 0)
	atomic.StoreUint64(&totalErrors, 0)
	atomic.StoreUint64(&totalDruidQueries, 0)
}

func DefaultSocketPath() string {
	runDir := "/run/redborder-alarm-engine"
	if fi, err := os.Stat(runDir); err == nil && fi.IsDir() {
		testFile := filepath.Join(runDir, ".test_write")
		if f, err := os.OpenFile(testFile, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0666); err == nil {
			f.Close()
			_ = os.Remove(testFile)
			return filepath.Join(runDir, "redborder-alarm-engine.sock")
		}
	}
	return "/tmp/redborder-alarm-engine.sock"
}

func ParseIPCAddress(addr string) (network, address string) {
	if addr == "" {
		return "unix", DefaultSocketPath()
	}
	if strings.HasPrefix(addr, "tcp://") {
		return "tcp", strings.TrimPrefix(addr, "tcp://")
	}
	if strings.Contains(addr, ":") {
		return "tcp", addr
	}
	return "unix", addr
}

func StartIPCServer(socketPath string, version string) (net.Listener, error) {
	network, address := ParseIPCAddress(socketPath)

	if network == "unix" {
		_ = os.Remove(address)
	}

	listener, err := net.Listen(network, address)
	if err != nil {
		return nil, err
	}

	if network == "unix" {
		_ = os.Chmod(address, 0666)
	}

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go handleIPCConnection(conn, version)
		}
	}()

	return listener, nil
}

func handleIPCConnection(conn net.Conn, version string) {
	defer conn.Close()

	buf := make([]byte, 1024)
	n, err := conn.Read(buf)
	if err != nil && err != io.EOF {
		return
	}

	cmd := "stats"
	if n > 0 {
		cmd = strings.ToLower(string(bytes.TrimSpace(buf[:n])))
	}

	switch cmd {
	case "stats", "status":
		stats := GetStats(version)
		data, err := json.MarshalIndent(stats, "", "  ")
		if err != nil {
			_, _ = conn.Write([]byte(`{"error": "failed to marshal stats"}` + "\n"))
			return
		}
		_, _ = conn.Write(data)
		_, _ = conn.Write([]byte("\n"))
	case "ping", "health":
		_, _ = conn.Write([]byte(`{"status": "ok", "message": "pong"}` + "\n"))
	case "reset":
		ResetStats()
		_, _ = conn.Write([]byte(`{"status": "ok", "message": "stats reset successfully"}` + "\n"))
	default:
		_, _ = conn.Write([]byte(`{"error": "unknown command"}` + "\n"))
	}
}

func SendIPCCommand(socketPath string, command string) (string, error) {
	network, address := ParseIPCAddress(socketPath)
	conn, err := net.DialTimeout(network, address, 2*time.Second)
	if err != nil {
		return "", fmt.Errorf("could not connect to daemon at %s (%s): %w", socketPath, network, err)
	}
	defer conn.Close()

	if _, err := conn.Write([]byte(command + "\n")); err != nil {
		return "", fmt.Errorf("error writing to socket: %w", err)
	}

	resp, err := io.ReadAll(conn)
	if err != nil {
		return "", fmt.Errorf("error reading from socket: %w", err)
	}

	return string(resp), nil
}

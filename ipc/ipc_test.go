package ipc

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestIPCServer(t *testing.T) {
	tmpDir, err := os.MkdirTemp("", "ipc_test_*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	sockPath := filepath.Join(tmpDir, "test.sock")
	listener, err := StartIPCServer(sockPath, "1.0.0-test")
	if err != nil {
		t.Fatalf("Failed to start IPC server: %v", err)
	}
	defer listener.Close()

	RecordEvaluation(true, nil)
	RecordEvaluation(false, nil)
	RecordDruidQuery()
	SetClusterInfo("node-test-1", 3)
	SetWorkerLimit(50)
	StartCycle()
	IncrActiveWorkers()
	IncrActiveWorkers()
	DecrActiveWorkers()
	RecordCycle(1, 10)

	resp, err := SendIPCCommand(sockPath, "stats")
	if err != nil {
		t.Fatalf("SendIPCCommand failed: %v", err)
	}

	var stats SystemStats
	if err := json.Unmarshal([]byte(resp), &stats); err != nil {
		t.Fatalf("Failed to unmarshal stats: %v (resp: %s)", err, resp)
	}

	if stats.NodeID != "node-test-1" {
		t.Errorf("Expected NodeID node-test-1, got %s", stats.NodeID)
	}
	if stats.ClusterNodes != 3 {
		t.Errorf("Expected ClusterNodes 3, got %d", stats.ClusterNodes)
	}
	if stats.WorkerLimit != 50 {
		t.Errorf("Expected WorkerLimit 50, got %d", stats.WorkerLimit)
	}
	if stats.WorkersInUse != 1 {
		t.Errorf("Expected WorkersInUse 1, got %d", stats.WorkersInUse)
	}
	if stats.PeakWorkersInUse != 2 {
		t.Errorf("Expected PeakWorkersInUse 2, got %d", stats.PeakWorkersInUse)
	}
	if stats.LastCyclePeakWorkers != 2 {
		t.Errorf("Expected LastCyclePeakWorkers 2, got %d", stats.LastCyclePeakWorkers)
	}
	if stats.TotalEvaluations != 2 {
		t.Errorf("Expected TotalEvaluations 2, got %d", stats.TotalEvaluations)
	}
	if stats.TotalFired != 1 {
		t.Errorf("Expected TotalFired 1, got %d", stats.TotalFired)
	}

	pingResp, err := SendIPCCommand(sockPath, "ping")
	if err != nil {
		t.Fatalf("SendIPCCommand ping failed: %v", err)
	}
	if !strings.Contains(pingResp, "pong") {
		t.Errorf("Expected pong in ping response, got %s", pingResp)
	}
}

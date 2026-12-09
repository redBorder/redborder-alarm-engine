package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"redborder-alarm-engine/client"
	"redborder-alarm-engine/cluster"
	"redborder-alarm-engine/druid"
	"redborder-alarm-engine/engine"
	"redborder-alarm-engine/ipc"
)

func TestFilterAlarmsForNode(t *testing.T) {
	// Group 1: Alarm 2 blocks Alarm 10
	// Group 2: Alarm 4 blocks Alarm 20
	// Group 3: Alarm 6 blocks Alarm 30
	alarms := []*engine.Alarm{
		{ID: 2, BlockedAlarmIDs: []int64{10}},
		{ID: 10, BlockedByAlarmIDs: []int64{2}},
		{ID: 4, BlockedAlarmIDs: []int64{20}},
		{ID: 20, BlockedByAlarmIDs: []int64{4}},
		{ID: 6, BlockedAlarmIDs: []int64{30}},
		{ID: 30, BlockedByAlarmIDs: []int64{6}},
	}

	totalNodes := 2
	node0Alarms := filterAlarmsForNode(alarms, totalNodes, 0)
	node1Alarms := filterAlarmsForNode(alarms, totalNodes, 1)

	if len(node0Alarms) == 0 || len(node1Alarms) == 0 {
		t.Fatalf("Expected groups to be distributed across both nodes, but got node0: %d, node1: %d", len(node0Alarms), len(node1Alarms))
	}

	// Verify total assigned alarms equals total input alarms
	if len(node0Alarms)+len(node1Alarms) != len(alarms) {
		t.Errorf("Expected total assigned alarms to be %d, got %d", len(alarms), len(node0Alarms)+len(node1Alarms))
	}
}

func TestFormatSafeRedisTarget(t *testing.T) {
	cfg := Config{
		RedisSentinelAddrs:  []string{"redis://:secretpass@sentinel-1:26380"},
		RedisSentinelMaster: "mymaster",
	}

	if got := formatSafeRedisTarget(cfg, cluster.ModeConnected); got != "sentinel[sentinel-1:26380]/mymaster" {
		t.Errorf("ModeConnected = %q, want %q", got, "sentinel[sentinel-1:26380]/mymaster")
	}
	if got := formatSafeRedisTarget(cfg, cluster.ModeSingleNode); got != "sentinel[sentinel-1:26380]/mymaster (standalone fallback)" {
		t.Errorf("ModeSingleNode = %q, want standalone fallback suffix", got)
	}
	if got := formatSafeRedisTarget(cfg, cluster.ModePausedClustered); got != "sentinel[sentinel-1:26380]/mymaster (paused: waiting for Sentinel)" {
		t.Errorf("ModePausedClustered = %q, want paused suffix", got)
	}
	if strings.Contains(formatSafeRedisTarget(cfg, cluster.ModePausedClustered), "secretpass") {
		t.Errorf("formatSafeRedisTarget leaked password")
	}
}

func TestProcessCycle_PausedClusteredSkipsEvaluationAndSetsClusterNodesZero(t *testing.T) {
	var webuiCalls int32
	webuiSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&webuiCalls, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer webuiSrv.Close()

	var druidCalls int32
	druidSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&druidCalls, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer druidSrv.Close()

	ring := cluster.NewNodeRing(nil, "paused-node")
	ring.ConfigureReconnect(cluster.RedisConnectConfig{
		SentinelAddrs:  []string{"127.0.0.1:26380"},
		SentinelMaster: "mymaster",
	}, cluster.ErrClusteredRequiresSentinel)

	ipc.SetClusterInfo("paused-node", 3)

	webuiClient := client.NewWebUIClient(webuiSrv.URL, "tok", false)
	druidClient := druid.NewClient(druidSrv.URL, false, false)

	processCycle(webuiClient, druidClient, ring, Config{WorkerLimit: 4})

	if got := atomic.LoadInt32(&webuiCalls); got != 0 {
		t.Fatalf("expected 0 WebUI calls while paused, got %d", got)
	}
	if got := atomic.LoadInt32(&druidCalls); got != 0 {
		t.Fatalf("expected 0 Druid calls while paused, got %d", got)
	}
	stats := ipc.GetStats("test")
	if stats.ClusterNodes != 0 {
		t.Fatalf("expected IPC ClusterNodes == 0 while paused, got %d", stats.ClusterNodes)
	}
}

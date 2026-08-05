package main

import (
	"testing"

	"redborder-alarm-engine/engine"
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

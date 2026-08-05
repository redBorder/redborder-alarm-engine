package cluster

import (
	"testing"
)

func TestNodeRing_Creation(t *testing.T) {
	ring := NewNodeRing(nil, "host1")
	if ring.NodeID() == "" {
		t.Errorf("Expected non-empty NodeID")
	}
}

func TestNodeRing_NilRedisFallback(t *testing.T) {
	ring := NewNodeRing(nil, "host1")
	myIndex, totalNodes, err := ring.GetClusterState()
	if err != nil {
		t.Errorf("Unexpected error: %v", err)
	}
	if myIndex != 0 || totalNodes != 1 {
		t.Errorf("Expected myIndex=0, totalNodes=1 on nil redis, got index=%d, total=%d", myIndex, totalNodes)
	}
}

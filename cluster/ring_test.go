package cluster

import (
	"testing"
	"time"

	"github.com/go-redis/redis/v8"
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

func TestNodeRing_FailoverGraceWindowPreservesShardAssignment(t *testing.T) {
	srv := newMockRESPServer(t, false)
	srv.SetMasterRole(0)
	srv.SetKV("redborder:alarm_engine:node:node-a:heartbeat", "alive")
	srv.SetKV("redborder:alarm_engine:node:node-b:heartbeat", "alive")

	rdb := redis.NewClient(&redis.Options{Addr: srv.addr})
	defer rdb.Close()

	ring := NewNodeRing(rdb, "node-b")
	// Shorten grace window for fast deterministic testing.
	ring.mu.Lock()
	ring.staleGrace = 150 * time.Millisecond
	ring.mu.Unlock()

	// 1. Initial live query populates cached state (node-b is index 1 of 2).
	myIdx, total, err := ring.GetClusterState()
	if err != nil {
		t.Fatalf("initial GetClusterState failed: %v", err)
	}
	if myIdx != 1 || total != 2 {
		t.Fatalf("initial state = (%d, %d), want (1, 2)", myIdx, total)
	}

	// 2. Simulate Redis error during master swap (READONLY / transient error) within grace window.
	srv.SetFailKeysErr("READONLY You can't write against a read only replica.")
	myIdx, total, err = ring.GetClusterState()
	if err != nil {
		t.Fatalf("during grace window on KEYS error: expected cached state, got err: %v", err)
	}
	if myIdx != 1 || total != 2 {
		t.Fatalf("during grace window on KEYS error: got (%d, %d), want cached (1, 2)", myIdx, total)
	}

	// 3. Simulate empty KEYS (fresh master without heartbeats yet) within grace window.
	srv.SetFailKeysErr("")
	srv.ClearKV()
	myIdx, total, err = ring.GetClusterState()
	if err != nil {
		t.Fatalf("during grace window on empty KEYS: unexpected err: %v", err)
	}
	if myIdx != 1 || total != 2 {
		t.Fatalf("during grace window on empty KEYS: got (%d, %d), want cached (1, 2)", myIdx, total)
	}

	// 4. Simulate node-b's own heartbeat temporarily missing (only node-a present) within grace window.
	srv.SetKV("redborder:alarm_engine:node:node-a:heartbeat", "alive")
	myIdx, total, err = ring.GetClusterState()
	if err != nil {
		t.Fatalf("during grace window with missing self key: unexpected err: %v", err)
	}
	if myIdx != 1 || total != 2 {
		t.Fatalf("during grace window with missing self key: got (%d, %d), want cached (1, 2) to prevent shard-0 collision", myIdx, total)
	}

	// 5. After grace window expires while Redis is still failing KEYS, must return error honestly.
	srv.SetFailKeysErr("ERR connection lost")
	time.Sleep(180 * time.Millisecond)
	_, _, err = ring.GetClusterState()
	if err == nil {
		t.Fatalf("expected error after grace window expired while Redis KEYS still failing, got nil")
	}

	// 6. Once Redis recovers with both node keys, live state returns and refreshes lastGoodAt.
	srv.SetFailKeysErr("")
	srv.SetKV("redborder:alarm_engine:node:node-a:heartbeat", "alive")
	srv.SetKV("redborder:alarm_engine:node:node-b:heartbeat", "alive")
	myIdx, total, err = ring.GetClusterState()
	if err != nil {
		t.Fatalf("after recovery GetClusterState failed: %v", err)
	}
	if myIdx != 1 || total != 2 {
		t.Fatalf("after recovery state = (%d, %d), want (1, 2)", myIdx, total)
	}

	// Confirm lastGoodAt was refreshed by verifying a new transient error is once again served from cache.
	srv.SetFailKeysErr("ERR brief glitch")
	myIdx, total, err = ring.GetClusterState()
	if err != nil {
		t.Fatalf("expected refreshed grace window to serve cached state, got err: %v", err)
	}
	if myIdx != 1 || total != 2 {
		t.Fatalf("expected refreshed cached state (1, 2), got (%d, %d)", myIdx, total)
	}
}

func TestNodeRing_StartHeartbeatAndIdempotentStop(t *testing.T) {
	srv := newMockRESPServer(t, false)
	srv.SetMasterRole(0)

	rdb := redis.NewClient(&redis.Options{Addr: srv.addr})
	defer rdb.Close()

	ring := NewNodeRing(rdb, "node-stop-test")
	ring.StartHeartbeat(25 * time.Millisecond)

	// Confirm heartbeat key was written.
	key := "redborder:alarm_engine:node:node-stop-test:heartbeat"
	if val, ok := srv.GetKV(key); !ok || val != "alive" {
		t.Fatalf("expected heartbeat key %q to be written, ok=%v val=%q", key, ok, val)
	}

	// Let at least one tick fire.
	time.Sleep(60 * time.Millisecond)

	// Stop cleanly and verify calling Stop twice is idempotent and removes the key.
	ring.Stop()
	ring.Stop()

	if _, ok := srv.GetKV(key); ok {
		t.Fatalf("expected heartbeat key %q to be deleted on Stop()", key)
	}

	// Verify no further heartbeats are written after Stop().
	time.Sleep(60 * time.Millisecond)
	if _, ok := srv.GetKV(key); ok {
		t.Fatalf("heartbeat goroutine kept writing key %q after Stop()", key)
	}
}

func TestNodeRing_LifecycleSafety(t *testing.T) {
	t.Run("Stop without StartHeartbeat does not panic or deadlock", func(t *testing.T) {
		srv := newMockRESPServer(t, false)
		srv.SetMasterRole(0)
		rdb := redis.NewClient(&redis.Options{Addr: srv.addr})
		defer rdb.Close()

		ring := NewNodeRing(rdb, "node-no-start")
		ring.Stop()
		ring.Stop()
	})

	t.Run("Double StartHeartbeat does not spawn duplicate tickers", func(t *testing.T) {
		srv := newMockRESPServer(t, false)
		srv.SetMasterRole(0)
		rdb := redis.NewClient(&redis.Options{Addr: srv.addr})
		defer rdb.Close()

		ring := NewNodeRing(rdb, "node-double-start")
		ring.StartHeartbeat(50 * time.Millisecond)
		firstSets := srv.SetCalls()
		ring.StartHeartbeat(50 * time.Millisecond)
		if srv.SetCalls() != firstSets {
			t.Errorf("second StartHeartbeat unexpectedly triggered SET (%d -> %d)", firstSets, srv.SetCalls())
		}
		ring.Stop()
	})

	t.Run("StartHeartbeat after Stop is a no-op and does not recreate key", func(t *testing.T) {
		srv := newMockRESPServer(t, false)
		srv.SetMasterRole(0)
		rdb := redis.NewClient(&redis.Options{Addr: srv.addr})
		defer rdb.Close()

		ring := NewNodeRing(rdb, "node-start-after-stop")
		ring.Stop()
		ring.StartHeartbeat(20 * time.Millisecond)

		time.Sleep(50 * time.Millisecond)
		key := "redborder:alarm_engine:node:node-start-after-stop:heartbeat"
		if _, ok := srv.GetKV(key); ok {
			t.Fatalf("StartHeartbeat after Stop unexpectedly created heartbeat key %q", key)
		}
	})

	t.Run("Stop cancels in-flight stalled SET promptly", func(t *testing.T) {
		srv := newMockRESPServer(t, false)
		srv.SetMasterRole(0)
		rdb := redis.NewClient(&redis.Options{
			Addr:       srv.addr,
			MaxRetries: -1,
		})
		defer rdb.Close()

		ring := NewNodeRing(rdb, "node-stalled-set")
		ring.StartHeartbeat(25 * time.Millisecond)

		stalledCh := make(chan struct{}, 1)
		srv.SetStallSet(3*time.Second, stalledCh)

		// Wait until a heartbeat tick enters the stalled SET on the server.
		select {
		case <-stalledCh:
		case <-time.After(1 * time.Second):
			t.Fatalf("timed out waiting for heartbeat tick to hit stalled SET")
		}

		start := time.Now()
		ring.Stop()
		elapsed := time.Since(start)

		if elapsed > 200*time.Millisecond {
			t.Fatalf("Stop() took %v while SET was stalled, want <200ms", elapsed)
		}
	})
}


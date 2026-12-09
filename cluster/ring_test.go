package cluster

import (
	"context"
	"errors"
	"net"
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

func waitForCondition(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func TestNodeRing_ReconnectAfterSentinelRecovery_3NodeCluster(t *testing.T) {
	master := newMockRESPServer(t, false)
	master.SetMasterRole(2)
	master.SetKV("redborder:alarm_engine:node:node-1:heartbeat", "alive")
	master.SetKV("redborder:alarm_engine:node:node-2:heartbeat", "alive")

	localReplica := newMockRESPServer(t, false)
	localReplica.SetSlaveRole(master.host, master.port)

	sentinel := newMockRESPServer(t, true)
	// Initially Sentinel is down (failing all commands).
	sentinel.SetFailAllErr("ERR sentinel down")

	cfg := RedisConnectConfig{
		URL:            localReplica.addr,
		SentinelAddrs:  []string{sentinel.addr},
		SentinelMaster: "mymaster",
	}

	// Simulate startup failure against failing Sentinel + clustered replica.
	_, initErr := ConnectRedisOnce(context.Background(), cfg)
	if !errors.Is(initErr, ErrClusteredRequiresSentinel) {
		t.Fatalf("expected ErrClusteredRequiresSentinel at startup, got: %v", initErr)
	}

	ring := NewNodeRing(nil, "node-3")
	ring.ConfigureReconnect(cfg, initErr)
	ring.StartHeartbeat(30 * time.Millisecond)
	defer ring.Stop()

	// While Sentinel is down, node must be paused (not evaluating in single-node mode).
	if ring.Mode() != ModePausedClustered {
		t.Fatalf("Mode() = %q, want %q", ring.Mode(), ModePausedClustered)
	}
	if ring.Client() != nil {
		t.Fatalf("Client() = non-nil while disconnected")
	}
	_, total, err := ring.GetClusterState()
	if !errors.Is(err, ErrClusteredRequiresSentinel) {
		t.Fatalf("GetClusterState() err = %v, want ErrClusteredRequiresSentinel", err)
	}
	if total != 0 {
		t.Fatalf("GetClusterState() total = %d, want 0 while paused", total)
	}

	// Bring Sentinel back online pointing to the 3-node cluster master.
	sentinel.SetSentinelMaster("mymaster", master.host, master.port)
	sentinel.SetFailAllErr("")

	waitForCondition(t, 3*time.Second, "ring reconnects to Sentinel and rejoins 3-node cluster", func() bool {
		return ring.Mode() == ModeConnected
	})

	if ring.Client() == nil {
		t.Fatalf("Client() is nil after reconnection")
	}

	myKey := "redborder:alarm_engine:node:node-3:heartbeat"
	waitForCondition(t, 1*time.Second, "node-3 heartbeat written to master", func() bool {
		v, ok := master.GetKV(myKey)
		return ok && v == "alive"
	})

	myIdx, total, err := ring.GetClusterState()
	if err != nil {
		t.Fatalf("GetClusterState() after recovery failed: %v", err)
	}
	if myIdx != 2 || total != 3 {
		t.Fatalf("GetClusterState() after recovery = (%d, %d), want (2, 3)", myIdx, total)
	}

	// Stop must remove heartbeat key and cleanly close and clear the internally created client.
	reconnectedClient := ring.Client()
	ring.Stop()
	if _, ok := master.GetKV(myKey); ok {
		t.Fatalf("expected heartbeat key %q to be deleted on Stop()", myKey)
	}
	if ring.Client() != nil {
		t.Fatalf("expected Client() to be nil after Stop() closed owned client")
	}
	if err := reconnectedClient.Ping(context.Background()).Err(); !errors.Is(err, redis.ErrClosed) {
		t.Fatalf("expected owned client to be closed on Stop(), got err: %v", err)
	}
}

func TestNodeRing_SingleNodeFallbackReconnectsWhenRedisRecovers(t *testing.T) {
	standalone := newMockRESPServer(t, false)
	standalone.SetMasterRole(0)
	standalone.SetFailAllErr("ERR redis restarting")

	deadSentinel := closedLocalAddr(t)
	cfg := RedisConnectConfig{
		URL:            standalone.addr,
		SentinelAddrs:  []string{deadSentinel},
		SentinelMaster: "mymaster",
	}

	_, initErr := ConnectRedisOnce(context.Background(), cfg)
	if initErr == nil {
		t.Fatalf("expected initial connection failure")
	}
	if errors.Is(initErr, ErrClusteredRequiresSentinel) {
		t.Fatalf("expected non-clustered error when Redis is unreachable, got: %v", initErr)
	}

	ring := NewNodeRing(nil, "solo-node")
	ring.ConfigureReconnect(cfg, initErr)
	ring.StartHeartbeat(30 * time.Millisecond)
	defer ring.Stop()

	// Real single-node with Redis down must continue evaluating in single-node mode.
	if ring.Mode() != ModeSingleNode {
		t.Fatalf("Mode() = %q, want %q", ring.Mode(), ModeSingleNode)
	}
	idx, total, err := ring.GetClusterState()
	if err != nil || idx != 0 || total != 1 {
		t.Fatalf("GetClusterState() while Redis down = (%d, %d, %v), want (0, 1, nil)", idx, total, err)
	}

	// Bring standalone Redis back online (0 replicas => verified single-node master).
	standalone.SetFailAllErr("")

	waitForCondition(t, 3*time.Second, "ring reconnects to standalone Redis", func() bool {
		return ring.Mode() == ModeConnected
	})

	myKey := "redborder:alarm_engine:node:solo-node:heartbeat"
	waitForCondition(t, 1*time.Second, "solo-node heartbeat written", func() bool {
		v, ok := standalone.GetKV(myKey)
		return ok && v == "alive"
	})
}

func TestNodeRing_SingleNodeTransitionsToStickyPausedClusteredThenRecovers(t *testing.T) {
	master := newMockRESPServer(t, false)
	master.SetMasterRole(2)
	master.SetKV("redborder:alarm_engine:node:node-1:heartbeat", "alive")

	localReplica := newMockRESPServer(t, false)
	localReplica.SetSlaveRole(master.host, master.port)
	// Initially BOTH Sentinel and local Redis are down.
	localReplica.SetFailAllErr("ERR local redis down")

	sentinel := newMockRESPServer(t, true)
	sentinel.SetFailAllErr("ERR sentinel down")

	cfg := RedisConnectConfig{
		URL:            localReplica.addr,
		SentinelAddrs:  []string{sentinel.addr},
		SentinelMaster: "mymaster",
	}

	_, initErr := ConnectRedisOnce(context.Background(), cfg)
	if initErr == nil || errors.Is(initErr, ErrClusteredRequiresSentinel) {
		t.Fatalf("expected generic unreachable error when both are down, got: %v", initErr)
	}

	ring := NewNodeRing(nil, "node-2")
	ring.ConfigureReconnect(cfg, initErr)
	ring.StartHeartbeat(30 * time.Millisecond)
	defer ring.Stop()

	// Starts in single-node mode because neither Sentinel nor Redis answered.
	if ring.Mode() != ModeSingleNode {
		t.Fatalf("initial Mode() = %q, want %q", ring.Mode(), ModeSingleNode)
	}

	// Local Redis comes up first as a replica -> ring must detect clustered topology and pause!
	localReplica.SetFailAllErr("")
	waitForCondition(t, 3*time.Second, "ring transitions to ModePausedClustered", func() bool {
		return ring.Mode() == ModePausedClustered
	})

	// Local Redis bounces again (unreachable) -> pause must remain STICKY (never revert to ModeSingleNode).
	localReplica.SetFailAllErr("ERR local redis bounced")
	time.Sleep(150 * time.Millisecond)
	if ring.Mode() != ModePausedClustered {
		t.Fatalf("Mode() reverted to %q after Redis bounce; pause must be sticky", ring.Mode())
	}

	// Sentinel comes back online -> ring reconnects and joins the cluster!
	sentinel.SetSentinelMaster("mymaster", master.host, master.port)
	sentinel.SetFailAllErr("")
	waitForCondition(t, 3*time.Second, "ring transitions from sticky pause to ModeConnected", func() bool {
		return ring.Mode() == ModeConnected
	})

	myIdx, total, err := ring.GetClusterState()
	if err != nil {
		t.Fatalf("GetClusterState() after recovery failed: %v", err)
	}
	if myIdx != 1 || total != 2 {
		t.Fatalf("GetClusterState() = (%d, %d), want (1, 2)", myIdx, total)
	}
}

func TestNodeRing_ReadOnlyTriggersSentinelReconnect(t *testing.T) {
	oldMaster := newMockRESPServer(t, false)
	oldMaster.SetMasterRole(0) // Initially standalone master

	newMaster := newMockRESPServer(t, false)
	newMaster.SetMasterRole(1)

	sentinel := newMockRESPServer(t, true)
	sentinel.SetSentinelMaster("mymaster", newMaster.host, newMaster.port)

	// Start connected to oldMaster via a standalone client (simulating startup standalone fallback).
	standaloneClient := redis.NewClient(&redis.Options{Addr: oldMaster.addr, MaxRetries: -1})
	defer standaloneClient.Close()

	ring := NewNodeRing(standaloneClient, "node-ro")
	ring.ConfigureReconnect(RedisConnectConfig{
		URL:            oldMaster.addr,
		SentinelAddrs:  []string{sentinel.addr},
		SentinelMaster: "mymaster",
	}, nil)
	ring.StartHeartbeat(25 * time.Millisecond)
	defer ring.Stop()

	key := "redborder:alarm_engine:node:node-ro:heartbeat"
	waitForCondition(t, 1*time.Second, "initial heartbeat on oldMaster", func() bool {
		_, ok := oldMaster.GetKV(key)
		return ok
	})

	// Demote oldMaster to a READONLY replica; after 3 consecutive READONLY heartbeats, ring upgrades via Sentinel.
	oldMaster.SetSlaveRole(newMaster.host, newMaster.port)

	waitForCondition(t, 3*time.Second, "heartbeat switches to newMaster via Sentinel", func() bool {
		v, ok := newMaster.GetKV(key)
		return ok && v == "alive"
	})

	// Caller-owned client must NOT be closed by NodeRing on swap.
	if err := standaloneClient.Ping(context.Background()).Err(); errors.Is(err, redis.ErrClosed) {
		t.Fatalf("NodeRing closed caller-owned client on swap")
	}
}

func TestNodeRing_ReadOnlyWithSentinelDownEntersPausedClusteredThenRecovers(t *testing.T) {
	oldMaster := newMockRESPServer(t, false)
	oldMaster.SetMasterRole(0)

	newMaster := newMockRESPServer(t, false)
	newMaster.SetMasterRole(2)
	newMaster.SetKV("redborder:alarm_engine:node:node-1:heartbeat", "alive")

	sentinel := newMockRESPServer(t, true)
	sentinel.SetFailAllErr("ERR sentinel down")

	callerClient := redis.NewClient(&redis.Options{Addr: oldMaster.addr, MaxRetries: -1})
	defer callerClient.Close()

	ring := NewNodeRing(callerClient, "node-ro-pause")
	ring.ConfigureReconnect(RedisConnectConfig{
		URL:            oldMaster.addr,
		SentinelAddrs:  []string{sentinel.addr},
		SentinelMaster: "mymaster",
	}, nil)
	ring.StartHeartbeat(25 * time.Millisecond)
	defer ring.Stop()

	key := "redborder:alarm_engine:node:node-ro-pause:heartbeat"
	waitForCondition(t, 1*time.Second, "initial heartbeat on oldMaster", func() bool {
		_, ok := oldMaster.GetKV(key)
		return ok
	})

	// Demote oldMaster to a READONLY replica while Sentinel is down.
	oldMaster.SetSlaveRole(newMaster.host, newMaster.port)

	// After 3 READONLY ticks, reconnect hits ErrClusteredRequiresSentinel and must detach into ModePausedClustered.
	waitForCondition(t, 3*time.Second, "ring detaches demoted replica into ModePausedClustered", func() bool {
		return ring.Mode() == ModePausedClustered
	})

	if _, total, err := ring.GetClusterState(); !errors.Is(err, ErrClusteredRequiresSentinel) || total != 0 {
		t.Fatalf("GetClusterState() while paused after READONLY = (total=%d, err=%v), want (0, ErrClusteredRequiresSentinel)", total, err)
	}
	if err := callerClient.Ping(context.Background()).Err(); errors.Is(err, redis.ErrClosed) {
		t.Fatalf("NodeRing closed caller-owned client when detaching")
	}

	// Recover Sentinel pointing to newMaster -> ring must reconnect and rejoin the cluster.
	sentinel.SetSentinelMaster("mymaster", newMaster.host, newMaster.port)
	sentinel.SetFailAllErr("")

	waitForCondition(t, 3*time.Second, "ring reconnects to newMaster once Sentinel recovers", func() bool {
		return ring.Mode() == ModeConnected
	})

	if v, ok := newMaster.GetKV(key); !ok || v != "alive" {
		t.Fatalf("expected heartbeat %q already written before publishing ModeConnected, ok=%v val=%q", key, ok, v)
	}
}

func TestNodeRing_StartHeartbeatZeroIntervalAndCallerOwnership(t *testing.T) {
	srv := newMockRESPServer(t, false)
	srv.SetMasterRole(0)

	callerClient := redis.NewClient(&redis.Options{Addr: srv.addr})
	defer callerClient.Close()

	ring := NewNodeRing(callerClient, "node-zero-interval")
	ring.StartHeartbeat(0) // Must not panic on non-positive interval.
	ring.Stop()
	ring.Stop()

	// Caller-owned client must remain open after Stop().
	if err := callerClient.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("caller-owned client should remain usable after ring.Stop(), got: %v", err)
	}
}

func TestNodeRing_StopCancelsInFlightReconnectPromptly(t *testing.T) {
	// Accept TCP connections and never reply so ConnectRedisOnce stalls until context cancel.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen stalled server: %v", err)
	}
	defer ln.Close()

	accepted := make(chan struct{}, 1)
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			select {
			case accepted <- struct{}{}:
			default:
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 64)
				_, _ = c.Read(buf)
				time.Sleep(5 * time.Second)
			}(conn)
		}
	}()

	ring := NewNodeRing(nil, "node-cancel-reconnect")
	ring.ConfigureReconnect(RedisConnectConfig{
		SentinelAddrs:  []string{ln.Addr().String()},
		SentinelMaster: "mymaster",
	}, ErrClusteredRequiresSentinel)
	ring.StartHeartbeat(20 * time.Millisecond)

	select {
	case <-accepted:
	case <-time.After(1 * time.Second):
		t.Fatalf("timed out waiting for background reconnect to dial stalled sentinel")
	}

	start := time.Now()
	ring.Stop()
	elapsed := time.Since(start)
	if elapsed > 500*time.Millisecond {
		t.Fatalf("Stop() took %v while reconnect was stalled, want <500ms", elapsed)
	}
}


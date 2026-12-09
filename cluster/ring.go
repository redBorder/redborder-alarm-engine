package cluster

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"redborder-alarm-engine/logger"

	"github.com/go-redis/redis/v8"
)

const (
	defaultStaleGrace          = 30 * time.Second
	defaultMaxReconnectDelay   = 30 * time.Second
	reconnectAttemptTimeout    = 8 * time.Second
	readOnlyReconnectThreshold = 3
)

// ClusterMode represents the current Redis coordination state of a NodeRing.
type ClusterMode string

const (
	ModeConnected       ClusterMode = "connected"
	ModeSingleNode      ClusterMode = "single_node"
	ModePausedClustered ClusterMode = "paused_clustered"
)

type NodeRing struct {
	rdb      *redis.Client
	ownedRDB bool
	nodeID   string
	ctx      context.Context

	mu              sync.RWMutex
	hasLastState    bool
	lastMyIndex     int
	lastTotalNodes  int
	lastGoodAt      time.Time
	staleGrace      time.Duration
	started         bool
	stopped         bool
	clusteredWait   bool
	hasReconnectCfg bool
	reconnectCfg    RedisConnectConfig

	stopCtx     context.Context
	stopCancel  context.CancelFunc
	stopOnce    sync.Once
	cleanupOnce sync.Once
	wg          sync.WaitGroup
}

func NewNodeRing(rdb *redis.Client, nodeID string) *NodeRing {
	if nodeID == "" {
		h, err := os.Hostname()
		if err == nil && h != "" {
			nodeID = h
		} else {
			nodeID = "node"
		}
	}
	stopCtx, stopCancel := context.WithCancel(context.Background())
	return &NodeRing{
		rdb:        rdb,
		nodeID:     nodeID,
		ctx:        context.Background(),
		staleGrace: defaultStaleGrace,
		stopCtx:    stopCtx,
		stopCancel: stopCancel,
	}
}

func (nr *NodeRing) NodeID() string {
	return nr.nodeID
}

// ConfigureReconnect enables background Redis reconnection in StartHeartbeat.
// If initialErr indicates a clustered topology requiring Sentinel and the ring
// currently has no Redis client, the ring enters ModePausedClustered until
// Sentinel recovers.
func (nr *NodeRing) ConfigureReconnect(cfg RedisConnectConfig, initialErr error) {
	cfgCopy := cfg
	if len(cfg.SentinelAddrs) > 0 {
		cfgCopy.SentinelAddrs = append([]string(nil), cfg.SentinelAddrs...)
	}

	nr.mu.Lock()
	defer nr.mu.Unlock()
	nr.reconnectCfg = cfgCopy
	nr.hasReconnectCfg = true
	if nr.rdb == nil && errors.Is(initialErr, ErrClusteredRequiresSentinel) {
		nr.clusteredWait = true
	}
}

// Mode returns the current coordination mode of the ring.
func (nr *NodeRing) Mode() ClusterMode {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	if nr.rdb != nil {
		return ModeConnected
	}
	if nr.clusteredWait {
		return ModePausedClustered
	}
	return ModeSingleNode
}

// Client returns the active Redis client, or nil while disconnected.
func (nr *NodeRing) Client() *redis.Client {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	return nr.rdb
}

func (nr *NodeRing) setClient(client *redis.Client, owned bool) (old *redis.Client, oldOwned bool, accepted bool) {
	nr.mu.Lock()
	defer nr.mu.Unlock()
	if nr.stopped {
		return nil, false, false
	}
	old = nr.rdb
	oldOwned = nr.ownedRDB
	nr.rdb = client
	nr.ownedRDB = owned
	nr.clusteredWait = false
	return old, oldOwned, true
}

func (nr *NodeRing) getReconnectConfig() (RedisConnectConfig, bool) {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	if !nr.hasReconnectCfg {
		return RedisConnectConfig{}, false
	}
	cfg := nr.reconnectCfg
	if len(cfg.SentinelAddrs) > 0 {
		cfg.SentinelAddrs = append([]string(nil), cfg.SentinelAddrs...)
	}
	return cfg, true
}

func isReadOnlyRedisError(err error) bool {
	return err != nil && strings.Contains(strings.ToUpper(err.Error()), "READONLY")
}

// StartHeartbeat maintains this node's presence in Redis every interval,
// and retries connecting in the background when configured via ConfigureReconnect.
// Calling StartHeartbeat more than once or after Stop is a safe no-op.
func (nr *NodeRing) StartHeartbeat(interval time.Duration) {
	if interval <= 0 {
		interval = 5 * time.Second
	}

	key := fmt.Sprintf("redborder:alarm_engine:node:%s:heartbeat", nr.nodeID)

	ttl := interval * 3
	if ttl < 15*time.Second {
		ttl = 15 * time.Second
	}

	grace := ttl * 2
	if grace < defaultStaleGrace {
		grace = defaultStaleGrace
	}

	nr.mu.Lock()
	if nr.started || nr.stopped {
		nr.mu.Unlock()
		return
	}
	nr.started = true
	if grace > nr.staleGrace {
		nr.staleGrace = grace
	}
	nr.wg.Add(1)
	nr.mu.Unlock()

	ioTimeout := interval / 2
	if ioTimeout > 3*time.Second {
		ioTimeout = 3 * time.Second
	}
	if ioTimeout < 1*time.Second {
		ioTimeout = 1 * time.Second
	}

	maxBackoff := interval * 6
	if maxBackoff > defaultMaxReconnectDelay {
		maxBackoff = defaultMaxReconnectDelay
	}
	maxBackoffTicks := int(maxBackoff / interval)
	if maxBackoffTicks < 1 {
		maxBackoffTicks = 1
	}

	sendHeartbeat := func() error {
		if nr.stopCtx.Err() != nil {
			return nil
		}
		rdb := nr.Client()
		if rdb == nil {
			return nil
		}
		ctx, cancel := context.WithTimeout(nr.stopCtx, ioTimeout)
		defer cancel()
		if err := rdb.Set(ctx, key, "alive", ttl).Err(); err != nil {
			if nr.stopCtx.Err() == nil {
				logger.Warn("[Cluster Error] Failed to update heartbeat in Redis: %v", err)
			}
			return err
		}
		return nil
	}

	attemptReconnect := func(reason string) bool {
		cfg, ok := nr.getReconnectConfig()
		if !ok || nr.stopCtx.Err() != nil {
			return false
		}

		ctx, cancel := context.WithTimeout(nr.stopCtx, reconnectAttemptTimeout)
		defer cancel()

		client, err := ConnectRedisOnce(ctx, cfg)
		if err != nil {
			if nr.stopCtx.Err() != nil {
				return false
			}
			if errors.Is(err, ErrClusteredRequiresSentinel) {
				var detached *redis.Client
				var detachedOwned bool
				nr.mu.Lock()
				wasPaused := nr.clusteredWait
				if nr.rdb != nil && reason == "readonly-replica" {
					detached = nr.rdb
					detachedOwned = nr.ownedRDB
					nr.rdb = nil
					nr.ownedRDB = false
				}
				if nr.rdb == nil {
					nr.clusteredWait = true
				}
				pausedNow := nr.clusteredWait
				nr.mu.Unlock()
				if detached != nil && detachedOwned {
					_ = detached.Close()
				}
				if pausedNow && !wasPaused {
					logger.Warn("[Cluster] Detected clustered Redis requiring Sentinel (%v); pausing evaluation until Sentinel recovers", err)
				}
			} else {
				logger.Warn("[Cluster] Background Redis reconnect failed (%s): %v", reason, err)
			}
			return false
		}

		// Register heartbeat on the new client BEFORE publishing it via setClient,
		// preventing a race where GetClusterState() reads KEYS without our own key.
		hbCtx, hbCancel := context.WithTimeout(nr.stopCtx, ioTimeout)
		hbErr := client.Set(hbCtx, key, "alive", ttl).Err()
		hbCancel()
		if hbErr != nil {
			_ = client.Close()
			if nr.stopCtx.Err() == nil {
				logger.Warn("[Cluster] Background Redis reconnect failed (%s): initial heartbeat SET failed: %v", reason, hbErr)
			}
			return false
		}

		old, oldOwned, accepted := nr.setClient(client, true)
		if !accepted {
			delCtx, delCancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = client.Del(delCtx, key).Err()
			delCancel()
			_ = client.Close()
			return false
		}
		if old != nil && oldOwned && old != client {
			_ = old.Close()
		}

		logger.Info("[Cluster] Reconnected to Redis in background (%s); rejoined cluster ring", reason)
		return true
	}

	_ = sendHeartbeat()
	if nr.stopCtx.Err() != nil {
		nr.wg.Done()
		return
	}

	ticker := time.NewTicker(interval)
	go func() {
		defer nr.wg.Done()
		defer ticker.Stop()

		backoffTicks := 1
		ticksUntilReconnect := 1
		consecutiveReadOnly := 0

		for {
			select {
			case <-nr.stopCtx.Done():
				return
			case <-ticker.C:
				if nr.Client() == nil {
					if _, ok := nr.getReconnectConfig(); ok {
						ticksUntilReconnect--
						if ticksUntilReconnect <= 0 {
							if attemptReconnect("disconnected") {
								backoffTicks = 1
								ticksUntilReconnect = 1
								consecutiveReadOnly = 0
							} else {
								backoffTicks *= 2
								if backoffTicks > maxBackoffTicks {
									backoffTicks = maxBackoffTicks
								}
								ticksUntilReconnect = backoffTicks
							}
						}
					}
					continue
				}

				if err := sendHeartbeat(); err != nil {
					if cfg, ok := nr.getReconnectConfig(); ok && len(cfg.SentinelAddrs) > 0 && isReadOnlyRedisError(err) {
						consecutiveReadOnly++
						if consecutiveReadOnly >= readOnlyReconnectThreshold {
							consecutiveReadOnly = 0
							if attemptReconnect("readonly-replica") {
								backoffTicks = 1
								ticksUntilReconnect = 1
							} else if nr.Client() == nil {
								// Detached into paused clustered mode; wait one backoff window before retrying.
								backoffTicks = 1
								ticksUntilReconnect = 1
							}
						}
					} else {
						consecutiveReadOnly = 0
					}
				} else {
					consecutiveReadOnly = 0
				}
			}
		}
	}()
}

// Stop stops the heartbeat loop, removes this node's heartbeat presence key
// from Redis on graceful shutdown, and closes any Redis client created by
// background reconnection. Calling Stop multiple times is safe.
func (nr *NodeRing) Stop() {
	nr.stopOnce.Do(func() {
		nr.mu.Lock()
		nr.stopped = true
		nr.stopCancel()
		nr.mu.Unlock()
	})
	nr.wg.Wait()

	nr.cleanupOnce.Do(func() {
		nr.mu.Lock()
		rdb := nr.rdb
		owned := nr.ownedRDB
		if owned {
			nr.rdb = nil
			nr.ownedRDB = false
		}
		nr.mu.Unlock()

		if rdb == nil {
			return
		}
		if nr.nodeID != "" {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			key := fmt.Sprintf("redborder:alarm_engine:node:%s:heartbeat", nr.nodeID)
			_ = rdb.Del(ctx, key).Err()
		}
		if owned {
			_ = rdb.Close()
		}
	})
}

func (nr *NodeRing) cachedStateWithinGrace() (myIndex int, totalNodes int, ok bool) {
	nr.mu.RLock()
	defer nr.mu.RUnlock()
	if !nr.hasLastState {
		return 0, 1, false
	}
	grace := nr.staleGrace
	if grace <= 0 {
		grace = defaultStaleGrace
	}
	if time.Since(nr.lastGoodAt) <= grace {
		return nr.lastMyIndex, nr.lastTotalNodes, true
	}
	return 0, 1, false
}

// GetClusterState returns my node index (0-based) and total active nodes.
func (nr *NodeRing) GetClusterState() (myIndex int, totalNodes int, err error) {
	nr.mu.RLock()
	rdb := nr.rdb
	paused := nr.clusteredWait
	nr.mu.RUnlock()

	if rdb == nil {
		if paused {
			return 0, 0, ErrClusteredRequiresSentinel
		}
		return 0, 1, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	keys, err := rdb.Keys(ctx, "redborder:alarm_engine:node:*:heartbeat").Result()
	if err != nil {
		if idx, total, ok := nr.cachedStateWithinGrace(); ok {
			logger.Warn("[Cluster Warning] Redis KEYS failed during transient outage (%v); using cached ring state (index=%d, total=%d)",
				err, idx, total)
			return idx, total, nil
		}
		return 0, 1, err
	}

	sort.Strings(keys)
	totalNodes = len(keys)
	myKey := fmt.Sprintf("redborder:alarm_engine:node:%s:heartbeat", nr.nodeID)
	for i, k := range keys {
		if k == myKey {
			nr.mu.Lock()
			nr.hasLastState = true
			nr.lastMyIndex = i
			nr.lastTotalNodes = totalNodes
			nr.lastGoodAt = time.Now()
			nr.mu.Unlock()
			return i, totalNodes, nil
		}
	}

	if idx, total, ok := nr.cachedStateWithinGrace(); ok {
		logger.Warn("[Cluster Warning] Local heartbeat key missing from Redis (keys=%d); using cached ring state (index=%d, total=%d) within failover grace window",
			totalNodes, idx, total)
		return idx, total, nil
	}

	if totalNodes == 0 {
		return 0, 1, nil
	}
	return 0, totalNodes, nil
}

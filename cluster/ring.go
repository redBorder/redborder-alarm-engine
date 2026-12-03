package cluster

import (
	"context"
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"redborder-alarm-engine/logger"

	"github.com/go-redis/redis/v8"
)

const defaultStaleGrace = 30 * time.Second

type NodeRing struct {
	rdb    *redis.Client
	nodeID string
	ctx    context.Context

	mu             sync.RWMutex
	hasLastState   bool
	lastMyIndex    int
	lastTotalNodes int
	lastGoodAt     time.Time
	staleGrace     time.Duration
	started        bool
	stopped        bool

	stopCtx    context.Context
	stopCancel context.CancelFunc
	stopOnce   sync.Once
	wg         sync.WaitGroup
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

// StartHeartbeat maintains this node's presence in Redis every interval.
// Calling StartHeartbeat more than once or after Stop is a safe no-op.
func (nr *NodeRing) StartHeartbeat(interval time.Duration) {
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

	sendHeartbeat := func() {
		if nr.rdb == nil || nr.stopCtx.Err() != nil {
			return
		}
		ctx, cancel := context.WithTimeout(nr.stopCtx, ioTimeout)
		defer cancel()
		if err := nr.rdb.Set(ctx, key, "alive", ttl).Err(); err != nil && nr.stopCtx.Err() == nil {
			logger.Warn("[Cluster Error] Failed to update heartbeat in Redis: %v", err)
		}
	}

	sendHeartbeat()
	if nr.stopCtx.Err() != nil {
		nr.wg.Done()
		return
	}

	ticker := time.NewTicker(interval)
	go func() {
		defer nr.wg.Done()
		defer ticker.Stop()
		for {
			select {
			case <-nr.stopCtx.Done():
				return
			case <-ticker.C:
				sendHeartbeat()
			}
		}
	}()
}

// Stop stops the heartbeat loop and removes this node's heartbeat presence key
// from Redis on graceful shutdown. Calling Stop multiple times is safe.
func (nr *NodeRing) Stop() {
	nr.stopOnce.Do(func() {
		nr.mu.Lock()
		nr.stopped = true
		nr.stopCancel()
		nr.mu.Unlock()
	})
	nr.wg.Wait()

	if nr.rdb == nil || nr.nodeID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	key := fmt.Sprintf("redborder:alarm_engine:node:%s:heartbeat", nr.nodeID)
	_ = nr.rdb.Del(ctx, key).Err()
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
	if nr.rdb == nil {
		return 0, 1, nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	keys, err := nr.rdb.Keys(ctx, "redborder:alarm_engine:node:*:heartbeat").Result()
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

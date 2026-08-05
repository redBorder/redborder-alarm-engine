package cluster

import (
	"context"
	"fmt"
	"log"
	"os"
	"sort"
	"time"

	"github.com/go-redis/redis/v8"
)

type NodeRing struct {
	rdb    *redis.Client
	nodeID string
	ctx    context.Context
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
	return &NodeRing{
		rdb:    rdb,
		nodeID: nodeID,
		ctx:    context.Background(),
	}
}

func (nr *NodeRing) NodeID() string {
	return nr.nodeID
}

// StartHeartbeat maintains this node's presence in Redis every interval.
func (nr *NodeRing) StartHeartbeat(interval time.Duration) {
	key := fmt.Sprintf("redborder:alarm_engine:node:%s:heartbeat", nr.nodeID)

	ttl := interval * 3
	if ttl < 15*time.Second {
		ttl = 15 * time.Second
	}

	ioTimeout := interval / 2
	if ioTimeout > 3*time.Second {
		ioTimeout = 3 * time.Second
	}
	if ioTimeout < 1*time.Second {
		ioTimeout = 1 * time.Second
	}

	sendHeartbeat := func() {
		if nr.rdb == nil {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), ioTimeout)
		defer cancel()
		if err := nr.rdb.Set(ctx, key, "alive", ttl).Err(); err != nil {
			log.Printf("[Cluster Error] Failed to update heartbeat in Redis: %v", err)
		}
	}

	sendHeartbeat()

	ticker := time.NewTicker(interval)
	go func() {
		for range ticker.C {
			sendHeartbeat()
		}
	}()
}

// Stop removes this node's heartbeat presence key from Redis on graceful shutdown.
func (nr *NodeRing) Stop() {
	if nr.rdb == nil || nr.nodeID == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	key := fmt.Sprintf("redborder:alarm_engine:node:%s:heartbeat", nr.nodeID)
	_ = nr.rdb.Del(ctx, key).Err()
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
		return 0, 1, err
	}

	sort.Strings(keys)
	totalNodes = len(keys)
	if totalNodes == 0 {
		return 0, 1, nil
	}

	myKey := fmt.Sprintf("redborder:alarm_engine:node:%s:heartbeat", nr.nodeID)
	for i, k := range keys {
		if k == myKey {
			return i, totalNodes, nil
		}
	}

	return 0, totalNodes, nil
}

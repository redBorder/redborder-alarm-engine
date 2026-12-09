package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"redborder-alarm-engine/client"
	"redborder-alarm-engine/cluster"
	"redborder-alarm-engine/druid"
	"redborder-alarm-engine/engine"
	"redborder-alarm-engine/ipc"
	"redborder-alarm-engine/logger"

	"github.com/go-redis/redis/v8"
)

var Version = "1.0.0"

func main() {
	// Handle CLI status/command mode
	for _, arg := range os.Args[1:] {
		cleanArg := strings.ToLower(strings.TrimPrefix(strings.TrimPrefix(arg, "-"), "-"))
		if cleanArg == "help" || cleanArg == "h" {
			PrintHelp()
			os.Exit(0)
		}
		if cleanArg == "status" || cleanArg == "stats" || cleanArg == "ping" || cleanArg == "reset" {
			cfg := LoadConfig()
			socketAddr := cfg.IpcSocketPath
			if socketAddr == "" {
				socketAddr = ipc.DefaultSocketPath()
			}
			resp, err := ipc.SendIPCCommand(socketAddr, cleanArg)
			if err != nil {
				fmt.Printf("Error: %v\n", err)
				os.Exit(1)
			}
			fmt.Print(resp)
			os.Exit(0)
		}
	}

	cfg := LoadConfig()
	logger.SetLevel(logger.ParseLevel(cfg.LogLevel))

	hostname, err := os.Hostname()
	if err != nil {
		hostname = "node"
	}

	socketPath := cfg.IpcSocketPath
	if socketPath == "" {
		socketPath = ipc.DefaultSocketPath()
	}
	ipcListener, err := ipc.StartIPCServer(socketPath, Version)
	if err != nil {
		logger.Warn("[IPC Warning] Failed to start status socket server on %s: %v", socketPath, err)
	} else {
		defer ipcListener.Close()
		logger.Info("[IPC] Status socket server listening on %s", socketPath)
	}

	redisCfg := cluster.RedisConnectConfig{
		URL:              cfg.RedisURL,
		Password:         cfg.RedisPassword,
		SentinelAddrs:    cfg.RedisSentinelAddrs,
		SentinelMaster:   cfg.RedisSentinelMaster,
		SentinelPassword: cfg.RedisSentinelPassword,
	}

	var rdb *redis.Client
	var redisConnectErr error
	if client, err := cluster.ConnectRedis(context.Background(), redisCfg); err != nil {
		redisConnectErr = err
		if errors.Is(err, cluster.ErrClusteredRequiresSentinel) {
			logger.Error("[Redis Error] Clustered Redis requires Sentinel (%v); pausing evaluation while retrying Sentinel in background", err)
		} else {
			logger.Error("[Redis Error] Failed to connect to Redis after retries: %v; continuing in standalone single-node mode while retrying in background", err)
		}
	} else {
		rdb = client
		defer rdb.Close()
	}

	nodeID := cfg.NodeID
	if nodeID == "" {
		nodeID = hostname
	}
	ring := cluster.NewNodeRing(rdb, nodeID)
	ring.ConfigureReconnect(redisCfg, redisConnectErr)
	ring.StartHeartbeat(cfg.HeartbeatInterval)

	webuiClient := client.NewWebUIClient(cfg.WebUIURL, cfg.InternalAPIToken, cfg.InsecureSkipVerify)
	druidClient := druid.NewClient(cfg.DruidURL, cfg.InsecureSkipVerify, cfg.Verbose)

	redisTarget := formatSafeRedisTarget(cfg, ring.Mode())
	logger.Info("[Engine] Starting redBorder Alarm Engine v%s (Node: %s | Redis: %s | WebUI: %s | Druid: %s | PollInterval: %ds | Workers: %d | LogLevel: %s)",
		Version, ring.NodeID(), redisTarget, cfg.WebUIURL, cfg.DruidURL, cfg.PollIntervalSec, cfg.WorkerLimit, logger.String(logger.GetLevel()))

	ipc.SetWorkerLimit(cfg.WorkerLimit)

	// Execute initial evaluation cycle immediately on startup
	processCycle(webuiClient, druidClient, ring, cfg)

	ticker := time.NewTicker(cfg.PollInterval)
	defer ticker.Stop()

	stopChan := make(chan os.Signal, 1)
	signal.Notify(stopChan, syscall.SIGINT, syscall.SIGTERM)

	for {
		select {
		case <-stopChan:
			logger.Info("[Engine] Shutting down gracefully...")
			ring.Stop()
			return
		case <-ticker.C:
			processCycle(webuiClient, druidClient, ring, cfg)
		}
	}
}

var (
	lastCycleTime          time.Time
	cycleMu                sync.Mutex
	lastTotalNodes         int
	lastMyIndex            int
	wasDruidUnhealthy      bool
	druidRecoveryStartTime time.Time
	stateMu                sync.Mutex
)

func processCycle(webui *client.WebUIClient, druidClient *druid.Client, ring *cluster.NodeRing, cfg Config) {
	cycleStart := time.Now()
	ipc.StartCycle()

	cycleMu.Lock()
	prevCycleTime := lastCycleTime
	cycleMu.Unlock()

	lastCycleStr := "N/A (first cycle)"
	if !prevCycleTime.IsZero() {
		lastCycleStr = fmt.Sprintf("%s (%v ago)", prevCycleTime.Format("15:04:05 UTC"), time.Since(prevCycleTime).Truncate(time.Second))
	}

	myIndex, totalNodes, err := ring.GetClusterState()
	if err != nil {
		if errors.Is(err, cluster.ErrClusteredRequiresSentinel) {
			ipc.SetClusterInfo(ring.NodeID(), 0)
			logger.Warn("[Cluster] Skipping evaluation cycle: waiting for Redis Sentinel reconnection (%v)", err)
		} else {
			logger.Error("[Cluster] Error getting cluster state: %v", err)
		}
		return
	}

	stateMu.Lock()
	membershipChanged := (lastTotalNodes != 0) && (lastTotalNodes != totalNodes || lastMyIndex != myIndex)
	if membershipChanged {
		logger.Warn("[Cluster Warning] Cluster membership changed (Nodes: %d -> %d | My Index: %d -> %d). Suppressing false alarms during failover transition.",
			lastTotalNodes, totalNodes, lastMyIndex, myIndex)
	}
	lastTotalNodes = totalNodes
	lastMyIndex = myIndex
	stateMu.Unlock()

	ipc.SetClusterInfo(ring.NodeID(), totalNodes)
	ipc.SetWorkerLimit(cfg.WorkerLimit)

	alarms, err := webui.FetchDueAlarms()
	if err != nil {
		logger.Error("[WebUI Error] Failed to fetch due alarms: %v", err)
		return
	}

	// Filter alarms assigned to this node using dependency group sharding
	myAlarms := filterAlarmsForNode(alarms, totalNodes, myIndex)

	if len(myAlarms) == 0 {
		cycleDuration := time.Since(cycleStart)
		cycleMu.Lock()
		lastCycleTime = cycleStart
		cycleMu.Unlock()
		ipc.RecordCycle(cycleDuration, 0)
		logger.Info("[Engine] Completed evaluation cycle in %v (0 due alarms assigned to node %d/%d | Total WebUI due alarms: %d)",
			cycleDuration.Truncate(time.Millisecond), myIndex+1, totalNodes, len(alarms))
		return
	}

	logger.Info("[Engine] Node %d/%d evaluating %d of %d total alarms", myIndex+1, totalNodes, len(myAlarms), len(alarms))

	// perform simple health ping check to Druid /status/health
	ctxFresh, cancelFresh := context.WithTimeout(context.Background(), 5*time.Second)
	druidHealthy, err := druidClient.CheckDatasourceFreshness(ctxFresh, "")
	cancelFresh()
	if err != nil || !druidHealthy {
		druidHealthy = false
		ipc.SetDruidHealth(false, "unhealthy (Druid /status/health unavailable)")
		logger.Warn("[Engine Warning] Druid /status/health returned unhealthy or unavailable")
	} else {
		ipc.SetDruidHealth(true, "healthy")
	}

	// calculate smooth query pacing delay to spread query dispatches evenly across cycle
	var pacingDelay time.Duration
	if cfg.QueryPacingMs > 0 {
		pacingDelay = time.Duration(cfg.QueryPacingMs) * time.Millisecond
	} else if len(myAlarms) > 0 && cfg.PollInterval > 0 {
		spreadWindow := time.Duration(float64(cfg.PollInterval) * 0.8)
		pacingDelay = spreadWindow / time.Duration(len(myAlarms))
		if pacingDelay > 500*time.Millisecond {
			pacingDelay = 500 * time.Millisecond
		}
	}

	guard := make(chan struct{}, cfg.WorkerLimit)
	resultsChan := make(chan engine.ResultPayload, len(myAlarms))
	var wg sync.WaitGroup

	cycleTimeout := time.Duration(cfg.PollIntervalSec)*time.Second + 30*time.Second
	if cycleTimeout < 60*time.Second {
		cycleTimeout = 60 * time.Second
	}
	cycleCtx, cancelCycle := context.WithTimeout(context.Background(), cycleTimeout)
	defer cancelCycle()

	for i, alarm := range myAlarms {
		if i > 0 && pacingDelay > 0 {
			time.Sleep(pacingDelay)
		}

		wg.Add(1)
		guard <- struct{}{}

		go func(a *engine.Alarm) {
			ipc.IncrActiveWorkers()
			defer ipc.DecrActiveWorkers()
			defer wg.Done()
			defer func() { <-guard }()

			queryCtx, queryCancel := context.WithTimeout(cycleCtx, 30*time.Second)
			defer queryCancel()

			start := time.Now()
			res := engine.EvaluateAlarm(queryCtx, a, druidClient, druidHealthy)
			res.Duration = time.Since(start)

			resultsChan <- res
		}(alarm)
	}

	wg.Wait()
	close(resultsChan)

	var results []engine.ResultPayload
	for r := range resultsChan {
		results = append(results, r)
	}

	druidErrorOccurred := false
	for _, r := range results {
		if r.Where == "error" {
			druidErrorOccurred = true
			break
		}
	}
	if druidErrorOccurred {
		logger.Warn("[Engine Warning] Mid-cycle Druid connection or HTTP error detected. Suppressing false bottom-limit alarms for this cycle.")
	}

	var validResults []engine.ResultPayload
	for i := range results {
		if results[i].Where == "bottom" {
			if druidErrorOccurred {
				results[i].Fired = false
				results[i].Where = "suppressed_midcycle_druid_error"
			} else if membershipChanged {
				results[i].Fired = false
				results[i].Where = "suppressed_cluster_failover"
			}
		}

		res := results[i]

		var evalErr error
		if res.Where == "error" {
			evalErr = fmt.Errorf("druid evaluation error")
		}
		ipc.RecordEvaluation(res.Fired, evalErr)

		valStr := "N/A"
		if res.Value != nil && !res.WasMissing {
			valStr = logFloat(*res.Value)
		} else if res.Value != nil && res.WasMissing && !res.Fired {
			valStr = "N/A"
		} else if res.Value != nil {
			valStr = logFloat(*res.Value)
		}

		if res.Fired {
			status := fmt.Sprintf("FIRED (%s limit)", res.Where)
			logger.Info("[Result] Alarm #%d (%s) | Status: %s | Measured: %s | Time: %v",
				res.AlarmID, res.AlarmName, status, valStr, res.Duration)
		} else if res.Where == "error" {
			status := "ERROR (Druid unavailable - skipped WebUI push)"
			logger.Error("[Result] Alarm #%d (%s) | Status: %s | Measured: %s | Time: %v",
				res.AlarmID, res.AlarmName, status, valStr, res.Duration)
		} else if res.Where == "suppressed_midcycle_druid_error" {
			status := "SUPPRESSED (Mid-cycle Druid error - skipped WebUI push)"
			logger.Warn("[Result] Alarm #%d (%s) | Status: %s | Measured: %s | Time: %v",
				res.AlarmID, res.AlarmName, status, valStr, res.Duration)
		} else if res.Where == "suppressed_cluster_failover" {
			status := "SUPPRESSED (Cluster failover transition - skipped WebUI push)"
			logger.Warn("[Result] Alarm #%d (%s) | Status: %s | Measured: %s | Time: %v",
				res.AlarmID, res.AlarmName, status, valStr, res.Duration)
		} else {
			status := "OK"
			logger.Debug("[Result] Alarm #%d (%s) | Status: %s | Measured: %s | Time: %v",
				res.AlarmID, res.AlarmName, status, valStr, res.Duration)
		}

		if res.Where != "error" && !strings.HasPrefix(res.Where, "suppressed_") && (res.Fired || res.Value != nil) {
			validResults = append(validResults, res)
		}
	}

	if len(validResults) > 0 {
		if err := webui.PushResults(validResults); err != nil {
			logger.Error("[WebUI Error] Failed to push %d alarm results to WebUI (%s): %v", len(validResults), cfg.WebUIURL, err)
		} else {
			logger.Debug("[WebUI] Pushed %d valid evaluation results successfully to %s", len(validResults), cfg.WebUIURL)
		}
	} else if len(myAlarms) > 0 {
		logger.Debug("[WebUI Info] Omitted pushing results for %d alarm(s) due to Druid error or ingestion stall.", len(myAlarms))
	}

	cycleDuration := time.Since(cycleStart)

	cycleMu.Lock()
	lastCycleTime = cycleStart
	cycleMu.Unlock()

	ipc.RecordCycle(cycleDuration, len(myAlarms))

	logger.Info("[Engine] Completed evaluation cycle in %v (Evaluated %d alarms | Last cycle: %s)",
		cycleDuration.Truncate(time.Millisecond), len(myAlarms), lastCycleStr)
}

func formatSafeRedisTarget(cfg Config, mode cluster.ClusterMode) string {
	var target string
	if len(cfg.RedisSentinelAddrs) > 0 {
		safe := make([]string, 0, len(cfg.RedisSentinelAddrs))
		for _, addr := range cfg.RedisSentinelAddrs {
			if norm := cluster.NormalizeRedisAddr(addr); norm != "" {
				safe = append(safe, norm)
			}
		}
		master := cfg.RedisSentinelMaster
		if master == "" {
			master = "mymaster"
		}
		target = fmt.Sprintf("sentinel[%s]/%s", strings.Join(safe, ","), master)
	} else {
		target = cluster.NormalizeRedisAddr(cfg.RedisURL)
		if target == "" {
			target = "none"
		}
	}
	switch mode {
	case cluster.ModePausedClustered:
		return target + " (paused: waiting for Sentinel)"
	case cluster.ModeSingleNode:
		return target + " (standalone fallback)"
	default:
		return target
	}
}

func logFloat(f float64) string {
	return fmt.Sprintf("%.2f", f)
}

func filterAlarmsForNode(alarms []*engine.Alarm, totalNodes, myIndex int) []*engine.Alarm {
	if totalNodes <= 1 {
		return alarms
	}

	parent := make(map[int64]int64)
	var find func(id int64) int64
	find = func(id int64) int64 {
		p, exists := parent[id]
		if !exists {
			parent[id] = id
			return id
		}
		if p == id {
			return id
		}
		parent[id] = find(p)
		return parent[id]
	}

	union := func(id1, id2 int64) {
		root1 := find(id1)
		root2 := find(id2)
		if root1 != root2 {
			if root1 < root2 {
				parent[root2] = root1
			} else {
				parent[root1] = root2
			}
		}
	}

	for _, a := range alarms {
		find(a.ID)
		for _, bID := range a.BlockedAlarmIDs {
			union(a.ID, bID)
		}
		for _, bByID := range a.BlockedByAlarmIDs {
			union(a.ID, bByID)
		}
	}

	// collect all distinct root IDs for the dependency groups
	rootSet := make(map[int64]bool)
	for _, a := range alarms {
		rootSet[find(a.ID)] = true
	}

	distinctRoots := make([]int64, 0, len(rootSet))
	for r := range rootSet {
		distinctRoots = append(distinctRoots, r)
	}
	sort.Slice(distinctRoots, func(i, j int) bool {
		return distinctRoots[i] < distinctRoots[j]
	})

	// assign group rank index % totalNodes to distribute groups evenly across cluster nodes
	nodeAssignment := make(map[int64]int)
	for idx, r := range distinctRoots {
		nodeAssignment[r] = idx % totalNodes
	}

	var myAlarms []*engine.Alarm
	for _, a := range alarms {
		root := find(a.ID)
		if nodeAssignment[root] == myIndex {
			myAlarms = append(myAlarms, a)
		}
	}
	return myAlarms
}

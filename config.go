package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"redborder-alarm-engine/logger"
)

type Config struct {
	RedisURL              string        `json:"redis_url" yaml:"redis_url"`
	RedisPassword         string        `json:"redis_password" yaml:"redis_password"`
	RedisSentinelAddrs    []string      `json:"redis_sentinel_addrs" yaml:"redis_sentinel_addrs"`
	RedisSentinelMaster   string        `json:"redis_sentinel_master" yaml:"redis_sentinel_master"`
	RedisSentinelPassword string        `json:"redis_sentinel_password" yaml:"redis_sentinel_password"`
	WebUIURL             string        `json:"webui_url" yaml:"webui_url"`
	DruidURL             string        `json:"druid_url" yaml:"druid_url"`
	InternalAPIToken     string        `json:"internal_api_token" yaml:"internal_api_token"`
	PollIntervalSec      int           `json:"poll_interval_sec" yaml:"poll_interval_sec"`
	HeartbeatIntervalSec int           `json:"heartbeat_interval_sec" yaml:"heartbeat_interval_sec"`
	WorkerLimit          int           `json:"worker_limit" yaml:"worker_limit"`
	Verbose              bool          `json:"verbose" yaml:"verbose"`
	LogLevel             string        `json:"log_level" yaml:"log_level"`
	InsecureSkipVerify   bool          `json:"insecure_skip_verify" yaml:"insecure_skip_verify"`
	IpcSocketPath            string        `json:"ipc_socket_path" yaml:"ipc_socket_path"`
	IngestionStallProtection  bool          `json:"ingestion_stall_protection" yaml:"ingestion_stall_protection"`
	MissingDataThresholdPct   float64       `json:"missing_data_threshold_pct" yaml:"missing_data_threshold_pct"`
	DruidRecoveryCooldownSec  int           `json:"druid_recovery_cooldown_sec" yaml:"druid_recovery_cooldown_sec"`
	QueryPacingMs             int           `json:"query_pacing_ms" yaml:"query_pacing_ms"`
	NodeID                    string        `json:"node_id" yaml:"node_id"`

	// Derived fields
	PollInterval      time.Duration `json:"-" yaml:"-"`
	HeartbeatInterval time.Duration `json:"-" yaml:"-"`
}

func LoadConfig() Config {
	var configFile string
	var verbose bool
	var insecure bool
	var socketPath string
	var logLevel string

	flag.Usage = PrintHelp

	flag.StringVar(&configFile, "config", "", "Path to YAML or JSON config file")
	flag.StringVar(&socketPath, "socket", "", "Path or TCP address for IPC socket server")
	flag.StringVar(&socketPath, "s", "", "Path or TCP address for IPC socket server (shorthand)")
	flag.StringVar(&logLevel, "log-level", "", "Log level: debug, info, warn, error")
	flag.StringVar(&logLevel, "l", "", "Log level (shorthand)")
	flag.BoolVar(&verbose, "v", false, "Enable verbose/debug evaluation logging")
	flag.BoolVar(&verbose, "verbose", false, "Enable verbose/debug evaluation logging")
	flag.BoolVar(&insecure, "insecure", false, "Disable TLS certificate verification for WebUI/Druid HTTPS requests")
	flag.BoolVar(&insecure, "k", false, "Disable TLS certificate verification (shorthand)")
	flag.BoolVar(&insecure, "insecure-skip-verify", false, "Disable TLS certificate verification")
	flag.Parse()

	if configFile == "" {
		configFile = os.Getenv("CONFIG_FILE")
	}

	// 1. Hardcoded defaults
	cfg := Config{
		RedisURL:                  "",
		RedisPassword:             "",
		WebUIURL:                  "http://localhost:3000",
		DruidURL:                  "http://localhost:8082",
		InternalAPIToken:          "secret-token",
		PollIntervalSec:           10,
		HeartbeatIntervalSec:      5,
		WorkerLimit:               50,
		Verbose:                   verbose,
		LogLevel:                  "info",
		InsecureSkipVerify:        insecure,
		IpcSocketPath:             socketPath,
		IngestionStallProtection:  true,
		MissingDataThresholdPct:   0.0,
		DruidRecoveryCooldownSec:  180,
	}

	// 2. Load from config file
	if configFile == "" && fileExists("config.yml") {
		configFile = "config.yml"
	}

	if configFile != "" {
		if err := loadConfigFile(configFile, &cfg); err != nil {
			logger.Warn("[Config Warning] Failed to read config file %s: %v", configFile, err)
		} else {
			logger.Info("[Config] Loaded configuration from %s", configFile)
		}
	}

	// Flag override
	if verbose {
		cfg.Verbose = true
		cfg.LogLevel = "debug"
	}
	if logLevel != "" {
		cfg.LogLevel = logLevel
	}
	if insecure {
		cfg.InsecureSkipVerify = true
	}

	// 3. Environment variables override
	applyRedisEnvAndDefaults(&cfg)
	if val := os.Getenv("WEBUI_URL"); val != "" {
		cfg.WebUIURL = val
	}
	if val := os.Getenv("DRUID_URL"); val != "" {
		cfg.DruidURL = val
	}
	if val := os.Getenv("INTERNAL_API_TOKEN"); val != "" {
		cfg.InternalAPIToken = val
	}
	if val := os.Getenv("POLL_INTERVAL_SEC"); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			cfg.PollIntervalSec = i
		}
	}
	if val := os.Getenv("HEARTBEAT_INTERVAL_SEC"); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			cfg.HeartbeatIntervalSec = i
		}
	}
	if val := os.Getenv("WORKER_LIMIT"); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			cfg.WorkerLimit = i
		}
	}
	if val := os.Getenv("LOG_LEVEL"); val != "" {
		cfg.LogLevel = val
	}
	if val := os.Getenv("VERBOSE"); val == "true" || val == "1" {
		cfg.Verbose = true
		cfg.LogLevel = "debug"
	}
	if val := os.Getenv("INSECURE_SKIP_VERIFY"); val == "true" || val == "1" {
		cfg.InsecureSkipVerify = true
	}
	if val := os.Getenv("INSECURE"); val == "true" || val == "1" {
		cfg.InsecureSkipVerify = true
	}
	if val := os.Getenv("IPC_SOCKET_PATH"); val != "" {
		cfg.IpcSocketPath = val
	}
	if val := os.Getenv("QUERY_PACING_MS"); val != "" {
		if i, err := strconv.Atoi(val); err == nil {
			cfg.QueryPacingMs = i
		}
	}
	if val := os.Getenv("NODE_ID"); val != "" {
		cfg.NodeID = val
	}

	cfg.PollInterval = time.Duration(cfg.PollIntervalSec) * time.Second
	cfg.HeartbeatInterval = time.Duration(cfg.HeartbeatIntervalSec) * time.Second

	return cfg
}

func applyRedisEnvAndDefaults(cfg *Config) {
	if val := os.Getenv("REDIS_URL"); val != "" {
		cfg.RedisURL = val
	}
	if val := os.Getenv("REDIS_PASSWORD"); val != "" {
		cfg.RedisPassword = val
	}
	if val, ok := os.LookupEnv("REDIS_SENTINEL_ADDRS"); ok {
		if strings.TrimSpace(val) == "" {
			cfg.RedisSentinelAddrs = nil
		} else {
			cfg.RedisSentinelAddrs = strings.Split(val, ",")
		}
	}
	if val := os.Getenv("REDIS_SENTINEL_MASTER"); val != "" {
		cfg.RedisSentinelMaster = val
	}
	if val := os.Getenv("REDIS_SENTINEL_PASSWORD"); val != "" {
		cfg.RedisSentinelPassword = val
	}

	cfg.RedisURL = strings.TrimSpace(cfg.RedisURL)
	cfg.RedisSentinelMaster = strings.TrimSpace(cfg.RedisSentinelMaster)

	var cleaned []string
	for _, addr := range cfg.RedisSentinelAddrs {
		if trimmed := strings.TrimSpace(addr); trimmed != "" {
			cleaned = append(cleaned, trimmed)
		}
	}
	cfg.RedisSentinelAddrs = cleaned

	if len(cfg.RedisSentinelAddrs) > 0 && cfg.RedisSentinelMaster == "" {
		cfg.RedisSentinelMaster = "mymaster"
	}
	if cfg.RedisURL == "" && len(cfg.RedisSentinelAddrs) == 0 {
		cfg.RedisURL = "localhost:6379"
	}
}

func loadConfigFile(path string, cfg *Config) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}

	if err := yaml.Unmarshal(data, cfg); err == nil {
		return nil
	}
	return json.Unmarshal(data, cfg)
}

func fileExists(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

func PrintHelp() {
	fmt.Println("redBorder Alarm Engine Microservice")
	fmt.Println()
	fmt.Println("Usage:")
	fmt.Println("  redborder-alarm-engine [options] [command]")
	fmt.Println()
	fmt.Println("Commands:")
	fmt.Println("  status, stats              Query running daemon and print JSON statistics")
	fmt.Println("  ping, health               Check if running daemon socket responds with pong")
	fmt.Println("  reset                      Reset statistics counters on running daemon")
	fmt.Println("  help                       Show this help information")
	fmt.Println()
	fmt.Println("Options:")
	fmt.Println("  -config <path>             Path to YAML or JSON config file (default: ./config.yml)")
	fmt.Println("  -socket, -s <path|addr>    Path to Unix socket or TCP address for IPC server")
	fmt.Println("                             Default: /run/redborder-alarm-engine/redborder-alarm-engine.sock")
	fmt.Println("  -l, -log-level <level>     Set logging verbosity: debug, info, warn, error (default: info)")
	fmt.Println("  -k, -insecure              Disable TLS certificate verification for HTTPS requests")
	fmt.Println("  -v, -verbose               Enable verbose/debug evaluation and Druid query logging")
	fmt.Println("  -h, --help                 Show this help information")
	fmt.Println()
	fmt.Println("Environment Variables:")
	fmt.Println("  CONFIG_FILE                Path to config file")
	fmt.Println("  REDIS_URL                  Redis address or URL (default: localhost:6379)")
	fmt.Println("  REDIS_PASSWORD             Redis password (default: empty)")
	fmt.Println("  REDIS_SENTINEL_ADDRS       Comma-separated Redis Sentinel host:port list")
	fmt.Println("  REDIS_SENTINEL_MASTER      Redis Sentinel master set name (default: mymaster)")
	fmt.Println("  REDIS_SENTINEL_PASSWORD    Redis Sentinel password (default: empty)")
	fmt.Println("  WEBUI_URL                  WebUI base URL (default: http://localhost:3000)")
	fmt.Println("  DRUID_URL                  Druid Broker URL (default: http://localhost:8082)")
	fmt.Println("  INTERNAL_API_TOKEN         Token for X-Internal-Token header (default: secret-token)")
	fmt.Println("  POLL_INTERVAL_SEC          Poll interval in seconds (default: 10)")
	fmt.Println("  HEARTBEAT_INTERVAL_SEC     Heartbeat interval in seconds (default: 5)")
	fmt.Println("  WORKER_LIMIT               Max concurrent worker goroutines (default: 50)")
	fmt.Println("  LOG_LEVEL                  Log level verbosity: debug, info, warn, error")
	fmt.Println("  IPC_SOCKET_PATH            IPC status socket address")
	fmt.Println("  INSECURE / INSECURE_SKIP_VERIFY  Set to true/1 to skip TLS verification")
	fmt.Println("  VERBOSE                    Set to true/1 to enable debug logging")
	fmt.Println()
	fmt.Println("Examples:")
	fmt.Println("  Run daemon with config file, log level debug and insecure TLS:")
	fmt.Println("    redborder-alarm-engine -config ./config.yml -k -l debug")
	fmt.Println()
	fmt.Println("  Query running daemon statistics:")
	fmt.Println("    redborder-alarm-engine status")
	fmt.Println()
	fmt.Println("  Reset statistics counters:")
	fmt.Println("    redborder-alarm-engine reset")
}

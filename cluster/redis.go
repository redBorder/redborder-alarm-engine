package cluster

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	"redborder-alarm-engine/logger"

	"github.com/go-redis/redis/v8"
)

// ErrClusteredRequiresSentinel indicates that Redis is running in a clustered
// or Sentinel-only topology and cannot safely fall back to standalone single-node mode.
var ErrClusteredRequiresSentinel = errors.New("clustered Redis requires Sentinel")

var (
	defaultSentinelPort    = "26380"
	defaultConnectBackoffs = []time.Duration{
		1 * time.Second,
		2 * time.Second,
		2 * time.Second,
		2 * time.Second,
	}
)

// RedisRole represents the parsed output of the Redis ROLE command.
type RedisRole struct {
	Role         string
	ReplicaCount int
	MasterHost   string
	MasterPort   int
}

// RedisConnectConfig holds all configuration needed to establish a Redis
// connection in Sentinel, standalone fallback, or legacy redis_url-only mode.
type RedisConnectConfig struct {
	URL              string
	Password         string
	Username         string
	DB               int
	SentinelAddrs    []string
	SentinelMaster   string
	SentinelPassword string
}

// NormalizeRedisAddr strips scheme, embedded credentials, and any trailing
// path/query/fragment, returning a safe bare host:port string. When a scheme
// is present and no port is specified, the default Redis port 6379 is added.
func NormalizeRedisAddr(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	hasScheme := strings.Contains(s, "://")
	parseInput := s
	if !hasScheme {
		parseInput = "redis://" + s
	}

	var host string
	if u, err := url.Parse(parseInput); err == nil &&
		u.Hostname() != "" &&
		(u.Port() == "" || isValidPort(u.Port())) &&
		!(hasHostPortAfterAt(u.Path) || (u.Path == "" && (hasHostPortAfterAt(u.RawQuery) || hasHostPortAfterAt(u.Fragment)))) {
		host = u.Host
	} else {
		rest := s
		if idx := strings.Index(rest, "://"); idx != -1 {
			rest = rest[idx+3:]
		}
		if idx := strings.LastIndex(rest, "@"); idx != -1 {
			rest = rest[idx+1:]
		}
		if idx := strings.IndexAny(rest, "/?#"); idx != -1 {
			rest = rest[:idx]
		}
		host = strings.TrimSpace(rest)
	}

	if host == "" {
		return ""
	}
	if hasScheme {
		if _, _, err := net.SplitHostPort(host); err != nil {
			host = net.JoinHostPort(strings.Trim(host, "[]"), "6379")
		}
	}
	return host
}

func hasHostPortAfterAt(s string) bool {
	idx := strings.LastIndex(s, "@")
	if idx == -1 {
		return false
	}
	cand := s[idx+1:]
	if cut := strings.IndexAny(cand, "/?#"); cut != -1 {
		cand = cand[:cut]
	}
	h, p, err := net.SplitHostPort(cand)
	return err == nil && h != "" && isValidPort(p)
}

func isValidPort(port string) bool {
	n, err := strconv.Atoi(port)
	return err == nil && n > 0 && n <= 65535
}

func hasRedisScheme(raw string) bool {
	lower := strings.ToLower(strings.TrimSpace(raw))
	return strings.HasPrefix(lower, "redis://") || strings.HasPrefix(lower, "rediss://")
}

func isRedissScheme(raw string) bool {
	return strings.HasPrefix(strings.ToLower(strings.TrimSpace(raw)), "rediss://")
}

type resolvedRedisParams struct {
	sentinelAddrs []string
	urlAddr       string
	masterName    string
	username      string
	password      string
	sentinelPass  string
	db            int
	standaloneTLS *tls.Config
	failoverTLS   *tls.Config
}

func resolveRedisConnectParams(cfg RedisConnectConfig) (resolvedRedisParams, error) {
	var (
		sentinelAddrs  []string
		useFailoverTLS bool
	)
	for _, raw := range cfg.SentinelAddrs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if hasRedisScheme(trimmed) {
			if _, err := redis.ParseURL(trimmed); err != nil {
				return resolvedRedisParams{}, fmt.Errorf("invalid Redis Sentinel URL for %s", NormalizeRedisAddr(trimmed))
			}
			if isRedissScheme(trimmed) {
				useFailoverTLS = true
			}
		}
		if addr := NormalizeRedisAddr(trimmed); addr != "" {
			sentinelAddrs = append(sentinelAddrs, addr)
		}
	}

	rawURL := strings.TrimSpace(cfg.URL)
	urlAddr := NormalizeRedisAddr(rawURL)

	var (
		urlUser       string
		urlPass       string
		urlDB         int
		standaloneTLS *tls.Config
	)
	if hasRedisScheme(rawURL) {
		opts, err := redis.ParseURL(rawURL)
		if err != nil || opts == nil {
			return resolvedRedisParams{}, fmt.Errorf("invalid Redis URL for %s", urlAddr)
		}
		urlUser = opts.Username
		urlPass = opts.Password
		urlDB = opts.DB
		if isRedissScheme(rawURL) {
			standaloneTLS = opts.TLSConfig
			if standaloneTLS == nil {
				standaloneTLS = &tls.Config{MinVersion: tls.VersionTLS12}
			}
			useFailoverTLS = true
		}
	}

	if len(sentinelAddrs) == 0 && urlAddr == "" {
		return resolvedRedisParams{}, fmt.Errorf("no Redis URL or Sentinel addresses configured")
	}

	password := cfg.Password
	if password == "" {
		password = urlPass
	}
	username := cfg.Username
	if username == "" {
		username = urlUser
	}
	db := cfg.DB
	if db == 0 {
		db = urlDB
	}
	masterName := strings.TrimSpace(cfg.SentinelMaster)
	if masterName == "" {
		masterName = "mymaster"
	}

	var failoverTLS *tls.Config
	if useFailoverTLS {
		failoverTLS = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	return resolvedRedisParams{
		sentinelAddrs: sentinelAddrs,
		urlAddr:       urlAddr,
		masterName:    masterName,
		username:      username,
		password:      password,
		sentinelPass:  cfg.SentinelPassword,
		db:            db,
		standaloneTLS: standaloneTLS,
		failoverTLS:   failoverTLS,
	}, nil
}

// QueryRedisRole executes ROLE against rdb and parses the response.
func QueryRedisRole(ctx context.Context, rdb *redis.Client) (RedisRole, error) {
	raw, err := rdb.Do(ctx, "ROLE").Result()
	if err != nil {
		return RedisRole{}, fmt.Errorf("ROLE command failed: %w", err)
	}

	arr, ok := raw.([]interface{})
	if !ok || len(arr) == 0 {
		return RedisRole{}, fmt.Errorf("malformed ROLE reply: expected non-empty array")
	}

	roleStr, ok := arr[0].(string)
	if !ok {
		return RedisRole{}, fmt.Errorf("malformed ROLE reply: role name is not a string")
	}
	roleName := strings.ToLower(strings.TrimSpace(roleStr))
	if roleName == "" {
		return RedisRole{}, fmt.Errorf("malformed ROLE reply: empty role name")
	}

	switch roleName {
	case "master":
		if len(arr) < 3 {
			return RedisRole{}, fmt.Errorf("malformed master ROLE reply: expected at least 3 elements, got %d", len(arr))
		}
		replicas, ok := arr[2].([]interface{})
		if !ok {
			return RedisRole{}, fmt.Errorf("malformed master ROLE reply: replica list is not an array")
		}
		return RedisRole{
			Role:         "master",
			ReplicaCount: len(replicas),
		}, nil

	case "slave", "replica":
		if len(arr) < 3 {
			return RedisRole{}, fmt.Errorf("malformed slave ROLE reply: expected at least 3 elements, got %d", len(arr))
		}
		host, ok := arr[1].(string)
		if !ok || strings.TrimSpace(host) == "" {
			return RedisRole{}, fmt.Errorf("malformed slave ROLE reply: invalid master host")
		}
		var port int
		switch v := arr[2].(type) {
		case int64:
			port = int(v)
		case string:
			parsed, err := strconv.Atoi(strings.TrimSpace(v))
			if err != nil {
				return RedisRole{}, fmt.Errorf("malformed slave ROLE reply: invalid master port string")
			}
			port = parsed
		default:
			return RedisRole{}, fmt.Errorf("malformed slave ROLE reply: unexpected port type %T", arr[2])
		}
		if port <= 0 || port > 65535 {
			return RedisRole{}, fmt.Errorf("malformed slave ROLE reply: master port out of range: %d", port)
		}
		return RedisRole{
			Role:       "slave",
			MasterHost: strings.TrimSpace(host),
			MasterPort: port,
		}, nil

	case "sentinel":
		return RedisRole{
			Role: "sentinel",
		}, nil

	default:
		return RedisRole{}, fmt.Errorf("unexpected Redis ROLE %q", roleName)
	}
}

// ConnectRedis connects to Redis using Sentinel discovery, ROLE-guarded
// standalone fallback, or legacy redis_url-only mode with bounded retries.
func ConnectRedis(ctx context.Context, cfg RedisConnectConfig) (*redis.Client, error) {
	return connectRedisWithRetries(ctx, cfg, defaultConnectBackoffs)
}

// ConnectRedisOnce performs a single Redis connection attempt without retry
// backoffs. Intended for background reconnection loops that manage their own
// backoff and cancellation.
func ConnectRedisOnce(ctx context.Context, cfg RedisConnectConfig) (*redis.Client, error) {
	return connectRedisOnce(ctx, cfg)
}

func connectRedisWithRetries(ctx context.Context, cfg RedisConnectConfig, backoffs []time.Duration) (*redis.Client, error) {
	var lastErr error
	totalAttempts := len(backoffs) + 1

	for attempt := 0; attempt < totalAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		rdb, err := connectRedisOnce(ctx, cfg)
		if err == nil {
			return rdb, nil
		}
		lastErr = err

		if attempt < len(backoffs) {
			delay := backoffs[attempt]
			logger.Warn("[Redis] Connection attempt %d/%d failed: %v (retrying in %v)",
				attempt+1, totalAttempts, err, delay)
			timer := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
	}

	return nil, lastErr
}

func connectRedisOnce(ctx context.Context, cfg RedisConnectConfig) (*redis.Client, error) {
	p, err := resolveRedisConnectParams(cfg)
	if err != nil {
		return nil, err
	}

	// Explicit Sentinel mode
	if len(p.sentinelAddrs) > 0 {
		rdb := newFailoverClient(p.masterName, p.sentinelAddrs, p.sentinelPass, p.username, p.password, p.db, p.failoverTLS)
		role, err := verifyPingAndRole(ctx, rdb)
		if err == nil && role.Role == "master" {
			logger.Info("[Redis] Connected via Sentinel (master=%s, sentinels=%v)", p.masterName, p.sentinelAddrs)
			return rdb, nil
		}
		_ = rdb.Close()

		sentinelErr := err
		if sentinelErr == nil {
			sentinelErr = fmt.Errorf("sentinel returned non-master node (role=%s)", role.Role)
		}

		if p.urlAddr == "" {
			return nil, fmt.Errorf("sentinel connection failed (%v): %w (%v)", p.sentinelAddrs, ErrClusteredRequiresSentinel, sentinelErr)
		}

		logger.Warn("[Redis] Sentinel discovery failed (%v): %v; checking %s for single-node fallback",
			p.sentinelAddrs, sentinelErr, p.urlAddr)

		fallbackClient := newStandaloneClient(p.urlAddr, p.username, p.password, p.db, p.standaloneTLS)
		fbRole, fbErr := verifyPingAndRole(ctx, fallbackClient)
		if fbErr != nil {
			_ = fallbackClient.Close()
			return nil, fmt.Errorf("sentinel failed (%v) and fallback to %s failed: %w", sentinelErr, p.urlAddr, fbErr)
		}

		if fbRole.Role == "master" && fbRole.ReplicaCount == 0 {
			logger.Warn("[Redis] Sentinel unavailable; using verified single-node standalone master at %s", p.urlAddr)
			return fallbackClient, nil
		}

		_ = fallbackClient.Close()
		return nil, fmt.Errorf("refusing standalone fallback to %s (role=%s, replicas=%d): %w (%v)",
			p.urlAddr, fbRole.Role, fbRole.ReplicaCount, ErrClusteredRequiresSentinel, sentinelErr)
	}

	// Legacy redis_url-only mode
	rdb := newStandaloneClient(p.urlAddr, p.username, p.password, p.db, p.standaloneTLS)
	role, err := verifyPingAndRole(ctx, rdb)
	if err != nil {
		_ = rdb.Close()
		return nil, fmt.Errorf("failed to connect to Redis at %s: %w", p.urlAddr, err)
	}

	if role.Role == "master" && role.ReplicaCount == 0 {
		logger.Info("[Redis] Connected to standalone Redis master at %s", p.urlAddr)
		return rdb, nil
	}

	if role.Role == "slave" || (role.Role == "master" && role.ReplicaCount > 0) {
		probeHost := p.urlAddr
		if h, _, splitErr := net.SplitHostPort(p.urlAddr); splitErr == nil {
			probeHost = h
		}
		probeAddr := net.JoinHostPort(strings.Trim(probeHost, "[]"), defaultSentinelPort)

		sentinelClient := newFailoverClient(p.masterName, []string{probeAddr}, p.sentinelPass, p.username, p.password, p.db, p.failoverTLS)
		sRole, sErr := verifyPingAndRole(ctx, sentinelClient)
		if sErr == nil && sRole.Role == "master" {
			_ = rdb.Close()
			logger.Info("[Redis] Auto-upgraded legacy redis_url (%s) to Sentinel (%s, master=%s)",
				p.urlAddr, probeAddr, p.masterName)
			return sentinelClient, nil
		}
		_ = sentinelClient.Close()

		if role.Role == "slave" {
			_ = rdb.Close()
			masterAddr := net.JoinHostPort(strings.Trim(role.MasterHost, "[]"), strconv.Itoa(role.MasterPort))
			redirectClient := newStandaloneClient(masterAddr, p.username, p.password, p.db, p.failoverTLS)
			rRole, rErr := verifyPingAndRole(ctx, redirectClient)
			if rErr != nil {
				_ = redirectClient.Close()
				return nil, fmt.Errorf("ROLE redirect from %s to master %s failed: %w", p.urlAddr, masterAddr, rErr)
			}
			if rRole.Role != "master" {
				_ = redirectClient.Close()
				return nil, fmt.Errorf("ROLE redirect target %s is not master (role=%s)", masterAddr, rRole.Role)
			}
			logger.Info("[Redis] Redirected from replica %s to master %s via ROLE", p.urlAddr, masterAddr)
			return redirectClient, nil
		}

		logger.Warn("[Redis] Sentinel auto-probe on %s failed; continuing with verified master at %s (replicas=%d)",
			probeAddr, p.urlAddr, role.ReplicaCount)
		return rdb, nil
	}

	_ = rdb.Close()
	return nil, fmt.Errorf("unexpected Redis role %q at %s", role.Role, p.urlAddr)
}

func newFailoverClient(masterName string, sentinelAddrs []string, sentinelPassword, username, password string, db int, tlsCfg *tls.Config) *redis.Client {
	return redis.NewFailoverClient(&redis.FailoverOptions{
		MasterName:       masterName,
		SentinelAddrs:    sentinelAddrs,
		SentinelPassword: sentinelPassword,
		Username:         username,
		Password:         password,
		DB:               db,
		TLSConfig:        tlsCfg,
		DialTimeout:      2 * time.Second,
		ReadTimeout:      3 * time.Second,
		WriteTimeout:     3 * time.Second,
		MaxRetries:       3,
	})
}

func newStandaloneClient(addr, username, password string, db int, tlsCfg *tls.Config) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr:         addr,
		Username:     username,
		Password:     password,
		DB:           db,
		TLSConfig:    tlsCfg,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  3 * time.Second,
		WriteTimeout: 3 * time.Second,
		MaxRetries:   3,
	})
}

func verifyPingAndRole(ctx context.Context, rdb *redis.Client) (RedisRole, error) {
	opCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	if err := rdb.Ping(opCtx).Err(); err != nil {
		return RedisRole{}, fmt.Errorf("PING failed: %w", err)
	}
	return QueryRedisRole(opCtx, rdb)
}

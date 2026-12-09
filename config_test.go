package main

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestLoadConfigFile_YAMLAndJSONSentinelFields(t *testing.T) {
	t.Run("YAML", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "config.yml")
		content := `
redis_url: " redis.service:26379 "
redis_password: "secret"
redis_sentinel_addrs:
  - " sentinel-1:26380 "
  - ""
  - "   "
  - "sentinel-2:26380"
redis_sentinel_master: " mycluster "
redis_sentinel_password: "sent-pass"
`
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatalf("write yaml: %v", err)
		}

		var cfg Config
		if err := loadConfigFile(path, &cfg); err != nil {
			t.Fatalf("loadConfigFile yaml failed: %v", err)
		}
		applyRedisEnvAndDefaults(&cfg)

		if cfg.RedisURL != "redis.service:26379" {
			t.Errorf("RedisURL = %q, want %q", cfg.RedisURL, "redis.service:26379")
		}
		if cfg.RedisPassword != "secret" {
			t.Errorf("RedisPassword = %q, want %q", cfg.RedisPassword, "secret")
		}
		wantAddrs := []string{"sentinel-1:26380", "sentinel-2:26380"}
		if !reflect.DeepEqual(cfg.RedisSentinelAddrs, wantAddrs) {
			t.Errorf("RedisSentinelAddrs = %v, want %v", cfg.RedisSentinelAddrs, wantAddrs)
		}
		if cfg.RedisSentinelMaster != "mycluster" {
			t.Errorf("RedisSentinelMaster = %q, want %q", cfg.RedisSentinelMaster, "mycluster")
		}
		if cfg.RedisSentinelPassword != "sent-pass" {
			t.Errorf("RedisSentinelPassword = %q, want %q", cfg.RedisSentinelPassword, "sent-pass")
		}
	})

	t.Run("JSON", func(t *testing.T) {
		dir := t.TempDir()
		path := filepath.Join(dir, "config.json")
		content := `{
  "redis_url": "redis.service:26379",
  "redis_password": "secret",
  "redis_sentinel_addrs": ["sentinel-1:26380", "  ", "sentinel-2:26380"],
  "redis_sentinel_master": "prodmaster",
  "redis_sentinel_password": "spass"
}`
		if err := os.WriteFile(path, []byte(content), 0600); err != nil {
			t.Fatalf("write json: %v", err)
		}

		var cfg Config
		if err := loadConfigFile(path, &cfg); err != nil {
			t.Fatalf("loadConfigFile json failed: %v", err)
		}
		applyRedisEnvAndDefaults(&cfg)

		wantAddrs := []string{"sentinel-1:26380", "sentinel-2:26380"}
		if !reflect.DeepEqual(cfg.RedisSentinelAddrs, wantAddrs) {
			t.Errorf("RedisSentinelAddrs = %v, want %v", cfg.RedisSentinelAddrs, wantAddrs)
		}
		if cfg.RedisSentinelMaster != "prodmaster" {
			t.Errorf("RedisSentinelMaster = %q, want %q", cfg.RedisSentinelMaster, "prodmaster")
		}
		if cfg.RedisSentinelPassword != "spass" {
			t.Errorf("RedisSentinelPassword = %q, want %q", cfg.RedisSentinelPassword, "spass")
		}
	})
}

func TestApplyRedisEnvAndDefaults_DefaultMasterWhenSentinelConfigured(t *testing.T) {
	cfg := Config{
		RedisSentinelAddrs: []string{" sentinel-1:26380 ", " ", ""},
	}
	applyRedisEnvAndDefaults(&cfg)

	wantAddrs := []string{"sentinel-1:26380"}
	if !reflect.DeepEqual(cfg.RedisSentinelAddrs, wantAddrs) {
		t.Errorf("RedisSentinelAddrs = %v, want %v", cfg.RedisSentinelAddrs, wantAddrs)
	}
	if cfg.RedisSentinelMaster != "mymaster" {
		t.Errorf("RedisSentinelMaster = %q, want %q", cfg.RedisSentinelMaster, "mymaster")
	}
}

func TestApplyRedisEnvAndDefaults_BlankOnlySentinelAddrsDoNotDefaultMaster(t *testing.T) {
	cfg := Config{
		RedisSentinelAddrs: []string{"", "   "},
	}
	applyRedisEnvAndDefaults(&cfg)

	if len(cfg.RedisSentinelAddrs) != 0 {
		t.Errorf("RedisSentinelAddrs = %v, want empty", cfg.RedisSentinelAddrs)
	}
	if cfg.RedisSentinelMaster != "" {
		t.Errorf("RedisSentinelMaster = %q, want empty", cfg.RedisSentinelMaster)
	}
}

func TestApplyRedisEnvAndDefaults_EnvOverrides(t *testing.T) {
	t.Setenv("REDIS_URL", " redis.env:26379 ")
	t.Setenv("REDIS_PASSWORD", "env-redis-pass")
	t.Setenv("REDIS_SENTINEL_ADDRS", " s1:26380 , , s2:26380 , ")
	t.Setenv("REDIS_SENTINEL_MASTER", " env-master ")
	t.Setenv("REDIS_SENTINEL_PASSWORD", "env-sent-pass")

	cfg := Config{
		RedisURL:              "localhost:6379",
		RedisPassword:         "old",
		RedisSentinelAddrs:    []string{"old:26380"},
		RedisSentinelMaster:   "old-master",
		RedisSentinelPassword: "old-sent",
	}
	applyRedisEnvAndDefaults(&cfg)

	if cfg.RedisURL != "redis.env:26379" {
		t.Errorf("RedisURL = %q, want %q", cfg.RedisURL, "redis.env:26379")
	}
	if cfg.RedisPassword != "env-redis-pass" {
		t.Errorf("RedisPassword = %q, want %q", cfg.RedisPassword, "env-redis-pass")
	}
	wantAddrs := []string{"s1:26380", "s2:26380"}
	if !reflect.DeepEqual(cfg.RedisSentinelAddrs, wantAddrs) {
		t.Errorf("RedisSentinelAddrs = %v, want %v", cfg.RedisSentinelAddrs, wantAddrs)
	}
	if cfg.RedisSentinelMaster != "env-master" {
		t.Errorf("RedisSentinelMaster = %q, want %q", cfg.RedisSentinelMaster, "env-master")
	}
	if cfg.RedisSentinelPassword != "env-sent-pass" {
		t.Errorf("RedisSentinelPassword = %q, want %q", cfg.RedisSentinelPassword, "env-sent-pass")
	}
}

func TestLoadConfigFile_LegacyRedisURLOnlyBackwardCompat(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "legacy.yml")
	content := `
redis_url: "redis.local:6379"
redis_password: "legacy-pass"
`
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatalf("write legacy yaml: %v", err)
	}

	var cfg Config
	if err := loadConfigFile(path, &cfg); err != nil {
		t.Fatalf("loadConfigFile legacy failed: %v", err)
	}
	applyRedisEnvAndDefaults(&cfg)

	if cfg.RedisURL != "redis.local:6379" {
		t.Errorf("RedisURL = %q, want %q", cfg.RedisURL, "redis.local:6379")
	}
	if cfg.RedisPassword != "legacy-pass" {
		t.Errorf("RedisPassword = %q, want %q", cfg.RedisPassword, "legacy-pass")
	}
	if len(cfg.RedisSentinelAddrs) != 0 {
		t.Errorf("RedisSentinelAddrs = %v, want empty", cfg.RedisSentinelAddrs)
	}
	if cfg.RedisSentinelMaster != "" {
		t.Errorf("RedisSentinelMaster = %q, want empty", cfg.RedisSentinelMaster)
	}
}

func TestApplyRedisEnvAndDefaults_SentinelOnlyDoesNotDefaultRedisURL(t *testing.T) {
	cfg := Config{
		RedisSentinelAddrs: []string{"redis.service:26380"},
	}
	applyRedisEnvAndDefaults(&cfg)

	if cfg.RedisURL != "" {
		t.Errorf("RedisURL = %q, want empty for Sentinel-only config", cfg.RedisURL)
	}
	if cfg.RedisSentinelMaster != "mymaster" {
		t.Errorf("RedisSentinelMaster = %q, want %q", cfg.RedisSentinelMaster, "mymaster")
	}
}

func TestApplyRedisEnvAndDefaults_EmptyConfigDefaultsRedisURL(t *testing.T) {
	var cfg Config
	applyRedisEnvAndDefaults(&cfg)

	if cfg.RedisURL != "localhost:6379" {
		t.Errorf("RedisURL = %q, want %q", cfg.RedisURL, "localhost:6379")
	}
	if len(cfg.RedisSentinelAddrs) != 0 {
		t.Errorf("RedisSentinelAddrs = %v, want empty", cfg.RedisSentinelAddrs)
	}
}

func TestApplyRedisEnvAndDefaults_EmptyEnvClearsFileSentinelAddrs(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	content := `
redis_sentinel_addrs: ["redis.service:26380"]
redis_sentinel_master: "mymaster"
`
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatalf("write yaml: %v", err)
	}

	t.Setenv("REDIS_SENTINEL_ADDRS", "")
	t.Setenv("REDIS_URL", "127.0.0.1:6379")

	var cfg Config
	if err := loadConfigFile(path, &cfg); err != nil {
		t.Fatalf("loadConfigFile failed: %v", err)
	}
	applyRedisEnvAndDefaults(&cfg)

	if len(cfg.RedisSentinelAddrs) != 0 {
		t.Errorf("RedisSentinelAddrs = %v, want empty when REDIS_SENTINEL_ADDRS=\"\"", cfg.RedisSentinelAddrs)
	}
	if cfg.RedisURL != "127.0.0.1:6379" {
		t.Errorf("RedisURL = %q, want %q", cfg.RedisURL, "127.0.0.1:6379")
	}
}

func TestLoadConfigFile_ExampleYAMLLoadsCleanly(t *testing.T) {
	var cfg Config
	if err := loadConfigFile("config.yml.example", &cfg); err != nil {
		t.Fatalf("loadConfigFile(config.yml.example) failed: %v", err)
	}
	applyRedisEnvAndDefaults(&cfg)

	wantAddrs := []string{"redis.service:26380"}
	if !reflect.DeepEqual(cfg.RedisSentinelAddrs, wantAddrs) {
		t.Errorf("RedisSentinelAddrs = %v, want %v", cfg.RedisSentinelAddrs, wantAddrs)
	}
	if cfg.RedisSentinelMaster != "mymaster" {
		t.Errorf("RedisSentinelMaster = %q, want %q", cfg.RedisSentinelMaster, "mymaster")
	}
	if cfg.RedisURL != "redis.service:26379" {
		t.Errorf("RedisURL = %q, want %q", cfg.RedisURL, "redis.service:26379")
	}
}

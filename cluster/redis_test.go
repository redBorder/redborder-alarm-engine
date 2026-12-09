package cluster

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"redborder-alarm-engine/logger"

	"github.com/go-redis/redis/v8"
)

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.buf.String()
}

// mockRESPServer is a lightweight in-process RESP2 server supporting both
// Redis master/replica and Redis Sentinel commands for race-safe tests.
type mockRESPServer struct {
	t        *testing.T
	ln       net.Listener
	host     string
	port     int
	addr     string

	mu              sync.Mutex
	isSentinel      bool
	requirePass     string
	role            string // "master", "slave", "sentinel"
	replicaCount    int
	masterHost      string
	masterPort      int
	readonly        bool
	rawRoleReply    string // if non-empty, returned verbatim for ROLE
	failKeysErr     string // if non-empty, returned as -ERR for KEYS
	failAllErr      string // if non-empty, returned as -ERR for all commands except AUTH
	stallSetDur     time.Duration
	stallSetNotify  chan struct{}
	sentinelMasters map[string][2]string
	kv              map[string]string
	commands        []string
	authCalls       int
	setCalls        int
	subscribers     map[chan string]struct{}
	conns           map[net.Conn]struct{}
	closeCh         chan struct{}
	closed          bool
	wg              sync.WaitGroup
}

func newMockRESPServer(t *testing.T, isSentinel bool) *mockRESPServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen mock RESP server: %v", err)
	}
	host, portStr, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		t.Fatalf("split host/port: %v", err)
	}
	port, _ := strconv.Atoi(portStr)

	role := "master"
	if isSentinel {
		role = "sentinel"
	}

	s := &mockRESPServer{
		t:               t,
		ln:              ln,
		host:            host,
		port:            port,
		addr:            ln.Addr().String(),
		isSentinel:      isSentinel,
		role:            role,
		sentinelMasters: make(map[string][2]string),
		kv:              make(map[string]string),
		subscribers:     make(map[chan string]struct{}),
		conns:           make(map[net.Conn]struct{}),
		closeCh:         make(chan struct{}),
	}

	s.wg.Add(1)
	go s.acceptLoop()
	t.Cleanup(s.Close)
	return s
}

func (s *mockRESPServer) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	close(s.closeCh)
	_ = s.ln.Close()
	for c := range s.conns {
		_ = c.Close()
	}
	for ch := range s.subscribers {
		close(ch)
		delete(s.subscribers, ch)
	}
	s.mu.Unlock()
	s.wg.Wait()
}

func (s *mockRESPServer) SetPassword(pass string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requirePass = pass
}

func (s *mockRESPServer) SetMasterRole(replicaCount int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.role = "master"
	s.replicaCount = replicaCount
	s.readonly = false
}

func (s *mockRESPServer) SetSlaveRole(masterHost string, masterPort int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.role = "slave"
	s.masterHost = masterHost
	s.masterPort = masterPort
	s.readonly = true
}

func (s *mockRESPServer) SetRawRoleReply(raw string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.rawRoleReply = raw
}

func (s *mockRESPServer) SetSentinelMaster(name, host string, port int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sentinelMasters[name] = [2]string{host, strconv.Itoa(port)}
}

func (s *mockRESPServer) SetKV(k, v string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kv[k] = v
}

func (s *mockRESPServer) GetKV(k string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.kv[k]
	return v, ok
}

func (s *mockRESPServer) DeleteKV(k string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.kv, k)
}

func (s *mockRESPServer) ClearKV() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.kv = make(map[string]string)
}

func (s *mockRESPServer) SetFailKeysErr(errMsg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failKeysErr = errMsg
}

func (s *mockRESPServer) SetFailAllErr(errMsg string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failAllErr = errMsg
}

func (s *mockRESPServer) SetStallSet(dur time.Duration, notify chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.stallSetDur = dur
	s.stallSetNotify = notify
}

func (s *mockRESPServer) AuthCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.authCalls
}

func (s *mockRESPServer) SetCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.setCalls
}

func (s *mockRESPServer) PublishSwitchMaster(masterName, oldHost string, oldPort int, newHost string, newPort int) {
	payload := fmt.Sprintf("%s %s %d %s %d", masterName, oldHost, oldPort, newHost, newPort)
	msg := fmt.Sprintf("*3\r\n$7\r\nmessage\r\n$14\r\n+switch-master\r\n$%d\r\n%s\r\n", len(payload), payload)
	s.mu.Lock()
	s.sentinelMasters[masterName] = [2]string{newHost, strconv.Itoa(newPort)}
	for ch := range s.subscribers {
		select {
		case ch <- msg:
		default:
		}
	}
	s.mu.Unlock()
}

func (s *mockRESPServer) SubscriberCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.subscribers)
}

func (s *mockRESPServer) acceptLoop() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = conn.Close()
			return
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go s.handleConn(conn)
	}
}

func (s *mockRESPServer) handleConn(conn net.Conn) {
	defer s.wg.Done()
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()

	reader := bufio.NewReader(conn)
	authed := false

	for {
		args, err := readRESPCommand(reader)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		cmd := strings.ToUpper(args[0])

		s.mu.Lock()
		s.commands = append(s.commands, cmd)
		reqPass := s.requirePass
		isSentinel := s.isSentinel
		failAll := s.failAllErr
		s.mu.Unlock()

		if cmd == "QUIT" {
			_, _ = conn.Write([]byte("+OK\r\n"))
			return
		}

		if cmd == "AUTH" {
			s.mu.Lock()
			s.authCalls++
			s.mu.Unlock()
			if reqPass == "" {
				_, _ = conn.Write([]byte("-ERR AUTH <password> called without any password configured for the default user.\r\n"))
				continue
			}
			pass := ""
			if len(args) == 2 {
				pass = args[1]
			} else if len(args) >= 3 {
				pass = args[2]
			}
			if pass == reqPass {
				authed = true
				_, _ = conn.Write([]byte("+OK\r\n"))
			} else {
				_, _ = conn.Write([]byte("-WRONGPASS invalid username-password pair\r\n"))
			}
			continue
		}

		if reqPass != "" && !authed {
			_, _ = conn.Write([]byte("-NOAUTH Authentication required.\r\n"))
			continue
		}

		if failAll != "" {
			_, _ = conn.Write([]byte("-" + failAll + "\r\n"))
			continue
		}

		switch cmd {
		case "PING":
			_, _ = conn.Write([]byte("+PONG\r\n"))
		case "SELECT", "CLIENT":
			_, _ = conn.Write([]byte("+OK\r\n"))
		case "ROLE":
			_, _ = conn.Write([]byte(s.buildRoleReply()))
		case "SENTINEL":
			if len(args) >= 3 && strings.EqualFold(args[1], "GET-MASTER-ADDR-BY-NAME") {
				s.mu.Lock()
				hp, ok := s.sentinelMasters[args[2]]
				s.mu.Unlock()
				if !ok {
					_, _ = conn.Write([]byte("*-1\r\n"))
				} else {
					resp := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(hp[0]), hp[0], len(hp[1]), hp[1])
					_, _ = conn.Write([]byte(resp))
				}
			} else if len(args) >= 2 && strings.EqualFold(args[1], "SENTINELS") {
				_, _ = conn.Write([]byte("*0\r\n"))
			} else {
				_, _ = conn.Write([]byte("*0\r\n"))
			}
		case "SUBSCRIBE":
			ch := make(chan string, 16)
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				return
			}
			s.subscribers[ch] = struct{}{}
			s.mu.Unlock()

			channelName := "+switch-master"
			if len(args) >= 2 {
				channelName = args[1]
			}
			ack := fmt.Sprintf("*3\r\n$9\r\nsubscribe\r\n$%d\r\n%s\r\n:1\r\n", len(channelName), channelName)
			if _, err := conn.Write([]byte(ack)); err != nil {
				s.removeSubscriber(ch)
				return
			}

			done := make(chan struct{})
			go func() {
				defer close(done)
				for {
					subArgs, err := readRESPCommand(reader)
					if err != nil {
						return
					}
					if len(subArgs) > 0 && strings.EqualFold(subArgs[0], "PING") {
						_, _ = conn.Write([]byte("*2\r\n$4\r\npong\r\n$0\r\n\r\n"))
					}
				}
			}()

			for {
				select {
				case <-done:
					s.removeSubscriber(ch)
					return
				case msg, ok := <-ch:
					if !ok {
						return
					}
					if _, err := conn.Write([]byte(msg)); err != nil {
						s.removeSubscriber(ch)
						return
					}
				}
			}
		case "SET":
			s.mu.Lock()
			s.setCalls++
			readonly := s.readonly
			stallDur := s.stallSetDur
			stallNotify := s.stallSetNotify
			if !isSentinel && !readonly && stallDur == 0 && len(args) >= 3 {
				s.kv[args[1]] = args[2]
			}
			s.mu.Unlock()

			if stallDur > 0 {
				if stallNotify != nil {
					select {
					case stallNotify <- struct{}{}:
					default:
					}
				}
				timer := time.NewTimer(stallDur)
				select {
				case <-timer.C:
				case <-s.closeCh:
					timer.Stop()
				}
				return
			}

			if isSentinel {
				_, _ = conn.Write([]byte("-ERR unknown command 'SET'\r\n"))
			} else if readonly {
				_, _ = conn.Write([]byte("-READONLY You can't write against a read only replica.\r\n"))
			} else {
				_, _ = conn.Write([]byte("+OK\r\n"))
			}
		case "GET":
			if len(args) < 2 {
				_, _ = conn.Write([]byte("$-1\r\n"))
				continue
			}
			s.mu.Lock()
			val, ok := s.kv[args[1]]
			s.mu.Unlock()
			if !ok {
				_, _ = conn.Write([]byte("$-1\r\n"))
			} else {
				_, _ = conn.Write([]byte(fmt.Sprintf("$%d\r\n%s\r\n", len(val), val)))
			}
		case "KEYS":
			s.mu.Lock()
			failKeys := s.failKeysErr
			var keys []string
			if failKeys == "" {
				pattern := "*"
				if len(args) >= 2 {
					pattern = args[1]
				}
				for k := range s.kv {
					if matchSimplePattern(pattern, k) {
						keys = append(keys, k)
					}
				}
			}
			s.mu.Unlock()
			if failKeys != "" {
				_, _ = conn.Write([]byte("-" + failKeys + "\r\n"))
				continue
			}
			var sb strings.Builder
			sb.WriteString(fmt.Sprintf("*%d\r\n", len(keys)))
			for _, k := range keys {
				sb.WriteString(fmt.Sprintf("$%d\r\n%s\r\n", len(k), k))
			}
			_, _ = conn.Write([]byte(sb.String()))
		case "DEL":
			deleted := 0
			s.mu.Lock()
			readonly := s.readonly
			if !readonly {
				for _, k := range args[1:] {
					if _, ok := s.kv[k]; ok {
						delete(s.kv, k)
						deleted++
					}
				}
			}
			s.mu.Unlock()
			if readonly {
				_, _ = conn.Write([]byte("-READONLY You can't write against a read only replica.\r\n"))
			} else {
				_, _ = conn.Write([]byte(fmt.Sprintf(":%d\r\n", deleted)))
			}
		default:
			_, _ = conn.Write([]byte("+OK\r\n"))
		}
	}
}

func (s *mockRESPServer) removeSubscriber(ch chan string) {
	s.mu.Lock()
	delete(s.subscribers, ch)
	s.mu.Unlock()
}

func (s *mockRESPServer) buildRoleReply() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rawRoleReply != "" {
		return s.rawRoleReply
	}
	switch s.role {
	case "master":
		var sb strings.Builder
		sb.WriteString(fmt.Sprintf("*3\r\n$6\r\nmaster\r\n:0\r\n*%d\r\n", s.replicaCount))
		for i := 0; i < s.replicaCount; i++ {
			host := fmt.Sprintf("10.0.0.%d", i+2)
			sb.WriteString(fmt.Sprintf("*3\r\n$%d\r\n%s\r\n$4\r\n6379\r\n$1\r\n0\r\n", len(host), host))
		}
		return sb.String()
	case "slave":
		return fmt.Sprintf("*5\r\n$5\r\nslave\r\n$%d\r\n%s\r\n:%d\r\n$9\r\nconnected\r\n:0\r\n",
			len(s.masterHost), s.masterHost, s.masterPort)
	case "sentinel":
		return "*2\r\n$8\r\nsentinel\r\n*1\r\n$8\r\nmymaster\r\n"
	default:
		return "*0\r\n"
	}
}

func matchSimplePattern(pattern, s string) bool {
	if pattern == "*" {
		return true
	}
	parts := strings.Split(pattern, "*")
	if len(parts) == 2 {
		return strings.HasPrefix(s, parts[0]) && strings.HasSuffix(s, parts[1]) && len(s) >= len(parts[0])+len(parts[1])
	}
	return s == pattern
}

func readRESPCommand(r *bufio.Reader) ([]string, error) {
	line, err := r.ReadString('\n')
	if err != nil {
		return nil, err
	}
	line = strings.TrimRight(line, "\r\n")
	if line == "" {
		return nil, nil
	}
	if line[0] != '*' {
		return strings.Fields(line), nil
	}
	count, err := strconv.Atoi(line[1:])
	if err != nil || count < 0 {
		return nil, fmt.Errorf("invalid array count: %q", line)
	}
	args := make([]string, 0, count)
	for i := 0; i < count; i++ {
		lenLine, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		lenLine = strings.TrimRight(lenLine, "\r\n")
		if len(lenLine) == 0 || lenLine[0] != '$' {
			return nil, fmt.Errorf("expected bulk string, got %q", lenLine)
		}
		n, err := strconv.Atoi(lenLine[1:])
		if err != nil || n < 0 {
			return nil, fmt.Errorf("invalid bulk length: %q", lenLine)
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:n]))
	}
	return args, nil
}

func closedLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("allocate closed port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func TestNormalizeRedisAddr(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{"empty", "", ""},
		{"spaces", "   ", ""},
		{"bare host port", "  redis.service:26379  ", "redis.service:26379"},
		{"scheme simple", "redis://redis.service:26379", "redis.service:26379"},
		{"rediss with db and query", "rediss://redis.service:26379/2?timeout=5#frag", "redis.service:26379"},
		{"password with special chars", "redis://user:p@ss#1?x%20/y@10.0.0.5:26379/0?db=1#sec", "10.0.0.5:26379"},
		{"password only with at and hash", "redis://:sec#r?e@t@redis.local:6379/1", "redis.local:6379"},
		{"ipv6 bare", "[::1]:26379", "[::1]:26379"},
		{"ipv6 with creds and path", "redis://:p@ss#?@[::1]:26379/0?foo=bar#baz", "[::1]:26379"},
		{"at in query", "redis://redis.service:26379/0?client=ops@host", "redis.service:26379"},
		{"creds and at in query", "redis://:pass@redis.service:26379/0?tag=a@b", "redis.service:26379"},
		{"at in fragment", "redis://redis.service:26379#section@1", "redis.service:26379"},
		{"portless redis scheme", "redis://redis.service", "redis.service:6379"},
		{"portless rediss scheme", "rediss://redis.service", "redis.service:6379"},
		{"portless ipv6 scheme", "redis://[::1]", "[::1]:6379"},
		{"unescaped hash in password", "redis://:12345#secret@host:26379/0", "host:26379"},
		{"unescaped slash after numeric password prefix", "redis://user:12345/secret@host:26379/0", "host:26379"},
		{"unescaped percent and at in password", "redis://:p@ss%word@host:26379?timeout=5", "host:26379"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := NormalizeRedisAddr(tc.in)
			if got != tc.want {
				t.Errorf("NormalizeRedisAddr(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestQueryRedisRole_EdgeCases(t *testing.T) {
	tests := []struct {
		name      string
		rawReply  string
		want      RedisRole
		wantError bool
	}{
		{
			name:     "master with 2 replicas",
			rawReply: "*3\r\n$6\r\nmaster\r\n:100\r\n*2\r\n*3\r\n$8\r\n10.0.0.2\r\n$4\r\n6379\r\n$1\r\n0\r\n*3\r\n$8\r\n10.0.0.3\r\n$4\r\n6379\r\n$1\r\n0\r\n",
			want:     RedisRole{Role: "master", ReplicaCount: 2},
		},
		{
			name:     "slave int64 port",
			rawReply: "*5\r\n$5\r\nslave\r\n$9\r\n10.0.0.10\r\n:26379\r\n$9\r\nconnected\r\n:0\r\n",
			want:     RedisRole{Role: "slave", MasterHost: "10.0.0.10", MasterPort: 26379},
		},
		{
			name:     "slave string port and IPv6 master",
			rawReply: "*5\r\n$5\r\nslave\r\n$11\r\n2001:db8::1\r\n$5\r\n26379\r\n$9\r\nconnected\r\n:0\r\n",
			want:     RedisRole{Role: "slave", MasterHost: "2001:db8::1", MasterPort: 26379},
		},
		{
			name:     "sentinel role",
			rawReply: "*2\r\n$8\r\nsentinel\r\n*1\r\n$8\r\nmymaster\r\n",
			want:     RedisRole{Role: "sentinel"},
		},
		{
			name:      "empty array",
			rawReply:  "*0\r\n",
			wantError: true,
		},
		{
			name:      "non-array reply",
			rawReply:  "+master\r\n",
			wantError: true,
		},
		{
			name:      "malformed master missing replicas",
			rawReply:  "*2\r\n$6\r\nmaster\r\n:0\r\n",
			wantError: true,
		},
		{
			name:      "malformed slave invalid port",
			rawReply:  "*5\r\n$5\r\nslave\r\n$9\r\n10.0.0.10\r\n$3\r\nabc\r\n$9\r\nconnected\r\n:0\r\n",
			wantError: true,
		},
		{
			name:      "unknown role",
			rawReply:  "*1\r\n$7\r\nunknown\r\n",
			wantError: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := newMockRESPServer(t, false)
			srv.SetRawRoleReply(tc.rawReply)

			rdb := redis.NewClient(&redis.Options{Addr: srv.addr})
			defer rdb.Close()

			got, err := QueryRedisRole(context.Background(), rdb)
			if tc.wantError {
				if err == nil {
					t.Fatalf("expected error, got role=%+v", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Errorf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestConnectRedis_NoPassSentinelWithRequirePassMaster(t *testing.T) {
	master := newMockRESPServer(t, false)
	master.SetPassword("master-secret")
	master.SetMasterRole(1)

	sentinel := newMockRESPServer(t, true)
	sentinel.SetSentinelMaster("mymaster", master.host, master.port)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
		SentinelAddrs:  []string{sentinel.addr},
		SentinelMaster: "mymaster",
		Password:       "master-secret",
	}, []time.Duration{20 * time.Millisecond})
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer rdb.Close()

	if err := rdb.Set(ctx, "alarm:test", "ok", time.Minute).Err(); err != nil {
		t.Fatalf("SET via failover client failed: %v", err)
	}
	if val, ok := master.GetKV("alarm:test"); !ok || val != "ok" {
		t.Fatalf("master did not receive SET: ok=%v val=%q", ok, val)
	}
	if sentinel.SetCalls() != 0 {
		t.Errorf("sentinel unexpectedly received %d SET calls", sentinel.SetCalls())
	}
	if sentinel.AuthCalls() != 0 {
		t.Errorf("nopass sentinel unexpectedly received %d AUTH calls", sentinel.AuthCalls())
	}
}

func TestConnectRedis_SentinelPasswordAndNoLogLeak(t *testing.T) {
	const (
		redisSecret    = "SUPER_SECRET_REDIS_PASS_999"
		sentinelSecret = "SUPER_SECRET_SENTINEL_PASS_888"
		urlSecret      = "SUPER_SECRET_URL_PASS_777"
	)

	var logBuf syncBuffer
	origLevel := logger.GetLevel()
	log.SetOutput(&logBuf)
	logger.SetLevel(logger.LevelDebug)
	t.Cleanup(func() {
		log.SetOutput(os.Stderr)
		logger.SetLevel(origLevel)
	})

	master := newMockRESPServer(t, false)
	master.SetPassword(redisSecret)
	master.SetMasterRole(1)

	sentinel := newMockRESPServer(t, true)
	sentinel.SetPassword(sentinelSecret)
	sentinel.SetSentinelMaster("mymaster", master.host, master.port)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
		URL:              fmt.Sprintf("redis://user:%s@%s/0", urlSecret, master.addr),
		Password:         redisSecret,
		SentinelAddrs:    []string{fmt.Sprintf("redis://:%s@%s", urlSecret, sentinel.addr)},
		SentinelMaster:   "mymaster",
		SentinelPassword: sentinelSecret,
	}, []time.Duration{20 * time.Millisecond})
	if err != nil {
		t.Fatalf("connect with sentinel password failed: %v", err)
	}
	defer rdb.Close()

	if sentinel.AuthCalls() == 0 {
		t.Errorf("expected AUTH call to password-protected sentinel")
	}

	// Also trigger a failure log with credentials in URL to confirm zero leakage on error paths.
	closed := closedLocalAddr(t)
	_, _ = connectRedisWithRetries(ctx, RedisConnectConfig{
		URL:              fmt.Sprintf("redis://user:%s@%s", urlSecret, closed),
		Password:         redisSecret,
		SentinelAddrs:    []string{closed},
		SentinelMaster:   "mymaster",
		SentinelPassword: sentinelSecret,
	}, nil)

	logs := logBuf.String()
	for _, secret := range []string{redisSecret, sentinelSecret, urlSecret} {
		if strings.Contains(logs, secret) {
			t.Errorf("log output leaked secret %q:\n%s", secret, logs)
		}
	}
}

func TestConnectRedis_SentinelNodeFailover(t *testing.T) {
	master := newMockRESPServer(t, false)
	master.SetMasterRole(1)

	sentinel2 := newMockRESPServer(t, true)
	sentinel2.SetSentinelMaster("mymaster", master.host, master.port)

	deadSentinel := closedLocalAddr(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
		SentinelAddrs:  []string{deadSentinel, sentinel2.addr},
		SentinelMaster: "mymaster",
	}, []time.Duration{20 * time.Millisecond})
	if err != nil {
		t.Fatalf("expected failover to 2nd sentinel, got error: %v", err)
	}
	defer rdb.Close()

	if err := rdb.Set(ctx, "k1", "v1", 0).Err(); err != nil {
		t.Fatalf("SET failed: %v", err)
	}
	if val, ok := master.GetKV("k1"); !ok || val != "v1" {
		t.Fatalf("master missing k1: ok=%v val=%q", ok, val)
	}
}

func TestConnectRedis_LiveMasterFailover(t *testing.T) {
	master1 := newMockRESPServer(t, false)
	master1.SetMasterRole(1)

	master2 := newMockRESPServer(t, false)
	master2.SetSlaveRole(master1.host, master1.port)

	sentinel := newMockRESPServer(t, true)
	sentinel.SetSentinelMaster("mymaster", master1.host, master1.port)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
		SentinelAddrs:  []string{sentinel.addr},
		SentinelMaster: "mymaster",
	}, []time.Duration{20 * time.Millisecond})
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	defer rdb.Close()

	if err := rdb.Set(ctx, "before", "m1", 0).Err(); err != nil {
		t.Fatalf("initial SET failed: %v", err)
	}

	// Wait briefly for go-redis PubSub listener to subscribe to +switch-master.
	deadline := time.Now().Add(2 * time.Second)
	for sentinel.SubscriberCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}

	// Demote master1 to READONLY replica and promote master2.
	master1.SetSlaveRole(master2.host, master2.port)
	master2.SetMasterRole(1)
	sentinel.PublishSwitchMaster("mymaster", master1.host, master1.port, master2.host, master2.port)

	// Subsequent writes must route to master2.
	var setErr error
	writeDeadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(writeDeadline) {
		setErr = rdb.Set(ctx, "after", "m2", 0).Err()
		if setErr == nil {
			if val, ok := master2.GetKV("after"); ok && val == "m2" {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("write after master failover did not route to master2 (last err=%v)", setErr)
}

func TestConnectRedis_SingleNodeAutoFallback(t *testing.T) {
	standalone := newMockRESPServer(t, false)
	standalone.SetMasterRole(0) // 0 replicas => genuine single-node standalone

	deadSentinel := closedLocalAddr(t)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
		URL:            standalone.addr,
		SentinelAddrs:  []string{deadSentinel},
		SentinelMaster: "mymaster",
	}, []time.Duration{20 * time.Millisecond})
	if err != nil {
		t.Fatalf("expected single-node standalone fallback to succeed, got: %v", err)
	}
	defer rdb.Close()

	if err := rdb.Set(ctx, "solo", "yes", 0).Err(); err != nil {
		t.Fatalf("SET on fallback client failed: %v", err)
	}
}

func TestConnectRedis_ClusterSafetyGuardRejectsNonStandaloneFallback(t *testing.T) {
	deadSentinel := closedLocalAddr(t)

	t.Run("rejects slave fallback", func(t *testing.T) {
		slave := newMockRESPServer(t, false)
		slave.SetSlaveRole("10.0.0.1", 26379)

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			URL:            slave.addr,
			SentinelAddrs:  []string{deadSentinel},
			SentinelMaster: "mymaster",
		}, []time.Duration{10 * time.Millisecond})
		if err == nil {
			_ = rdb.Close()
			t.Fatalf("expected slave fallback to be rejected, but succeeded")
		}
		if !errors.Is(err, ErrClusteredRequiresSentinel) {
			t.Errorf("expected ErrClusteredRequiresSentinel, got: %v", err)
		}
	})

	t.Run("rejects clustered master with replicas fallback", func(t *testing.T) {
		clusteredMaster := newMockRESPServer(t, false)
		clusteredMaster.SetMasterRole(2) // >0 replicas => cluster node

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			URL:            clusteredMaster.addr,
			SentinelAddrs:  []string{deadSentinel},
			SentinelMaster: "mymaster",
		}, []time.Duration{10 * time.Millisecond})
		if err == nil {
			_ = rdb.Close()
			t.Fatalf("expected master-with-replicas fallback to be rejected, but succeeded")
		}
		if !errors.Is(err, ErrClusteredRequiresSentinel) {
			t.Errorf("expected ErrClusteredRequiresSentinel, got: %v", err)
		}
	})

	t.Run("sentinel-only config without redis_url returns ErrClusteredRequiresSentinel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		rdb, err := ConnectRedisOnce(ctx, RedisConnectConfig{
			SentinelAddrs:  []string{deadSentinel},
			SentinelMaster: "mymaster",
		})
		if err == nil {
			_ = rdb.Close()
			t.Fatalf("expected sentinel-only failure, but succeeded")
		}
		if !errors.Is(err, ErrClusteredRequiresSentinel) {
			t.Errorf("expected ErrClusteredRequiresSentinel for sentinel-only config, got: %v", err)
		}
	})

	t.Run("both sentinel and redis_url unreachable does not return ErrClusteredRequiresSentinel", func(t *testing.T) {
		deadRedis := closedLocalAddr(t)
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		rdb, err := ConnectRedisOnce(ctx, RedisConnectConfig{
			URL:            deadRedis,
			SentinelAddrs:  []string{deadSentinel},
			SentinelMaster: "mymaster",
		})
		if err == nil {
			_ = rdb.Close()
			t.Fatalf("expected error when both sentinel and redis_url are unreachable, but succeeded")
		}
		if errors.Is(err, ErrClusteredRequiresSentinel) {
			t.Errorf("unexpected ErrClusteredRequiresSentinel when Redis is unreachable: %v", err)
		}
	})
}

func TestConnectRedis_LegacyURLOnlyModes(t *testing.T) {
	t.Run("standalone master 0 replicas", func(t *testing.T) {
		standalone := newMockRESPServer(t, false)
		standalone.SetPassword("urlpass")
		standalone.SetMasterRole(0)

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			URL: fmt.Sprintf("redis://:urlpass@%s/0", standalone.addr),
		}, []time.Duration{10 * time.Millisecond})
		if err != nil {
			t.Fatalf("legacy standalone failed: %v", err)
		}
		defer rdb.Close()

		if err := rdb.Set(ctx, "legacy", "1", 0).Err(); err != nil {
			t.Fatalf("SET failed: %v", err)
		}
	})

	t.Run("auto-upgrade to Sentinel when URL hits cluster slave", func(t *testing.T) {
		master := newMockRESPServer(t, false)
		master.SetMasterRole(1)

		slave := newMockRESPServer(t, false)
		slave.SetSlaveRole(master.host, master.port)

		sentinel := newMockRESPServer(t, true)
		sentinel.SetSentinelMaster("mymaster", master.host, master.port)

		origPort := defaultSentinelPort
		defaultSentinelPort = strconv.Itoa(sentinel.port)
		t.Cleanup(func() { defaultSentinelPort = origPort })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			URL: slave.addr,
		}, []time.Duration{10 * time.Millisecond})
		if err != nil {
			t.Fatalf("auto-Sentinel upgrade failed: %v", err)
		}
		defer rdb.Close()

		if err := rdb.Set(ctx, "upgraded", "yes", 0).Err(); err != nil {
			t.Fatalf("SET after auto-upgrade failed: %v", err)
		}
		if val, ok := master.GetKV("upgraded"); !ok || val != "yes" {
			t.Fatalf("master did not receive write after auto-upgrade")
		}
	})

	t.Run("ROLE redirect when Sentinel absent", func(t *testing.T) {
		master := newMockRESPServer(t, false)
		master.SetMasterRole(1)

		slave := newMockRESPServer(t, false)
		slave.SetSlaveRole(master.host, master.port)

		deadAddr := closedLocalAddr(t)
		_, deadPort, _ := net.SplitHostPort(deadAddr)

		origPort := defaultSentinelPort
		defaultSentinelPort = deadPort
		t.Cleanup(func() { defaultSentinelPort = origPort })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			URL: slave.addr,
		}, []time.Duration{10 * time.Millisecond})
		if err != nil {
			t.Fatalf("ROLE redirect failed: %v", err)
		}
		defer rdb.Close()

		if err := rdb.Set(ctx, "redirected", "ok", 0).Err(); err != nil {
			t.Fatalf("SET after ROLE redirect failed: %v", err)
		}
		if val, ok := master.GetKV("redirected"); !ok || val != "ok" {
			t.Fatalf("master did not receive write after ROLE redirect")
		}
	})

	t.Run("clustered master kept when Sentinel absent", func(t *testing.T) {
		master := newMockRESPServer(t, false)
		master.SetMasterRole(1)

		deadAddr := closedLocalAddr(t)
		_, deadPort, _ := net.SplitHostPort(deadAddr)

		origPort := defaultSentinelPort
		defaultSentinelPort = deadPort
		t.Cleanup(func() { defaultSentinelPort = origPort })

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			URL: master.addr,
		}, []time.Duration{10 * time.Millisecond})
		if err != nil {
			t.Fatalf("legacy clustered master fallback failed: %v", err)
		}
		defer rdb.Close()

		if err := rdb.Set(ctx, "kept", "yes", 0).Err(); err != nil {
			t.Fatalf("SET failed: %v", err)
		}
	})
}

func TestConnectRedis_StartupRetriesAndContextCancel(t *testing.T) {
	t.Run("succeeds on later attempt", func(t *testing.T) {
		master := newMockRESPServer(t, false)
		master.SetMasterRole(1)

		sentinel := newMockRESPServer(t, true)
		// Initially master is not registered on sentinel so attempt 1 fails.
		go func() {
			time.Sleep(60 * time.Millisecond)
			sentinel.SetSentinelMaster("mymaster", master.host, master.port)
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			SentinelAddrs:  []string{sentinel.addr},
			SentinelMaster: "mymaster",
		}, []time.Duration{40 * time.Millisecond, 40 * time.Millisecond, 40 * time.Millisecond})
		if err != nil {
			t.Fatalf("expected retry to succeed, got: %v", err)
		}
		defer rdb.Close()
	})

	t.Run("cancels promptly mid-backoff", func(t *testing.T) {
		dead := closedLocalAddr(t)

		ctx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
		defer cancel()

		start := time.Now()
		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			SentinelAddrs:  []string{dead},
			SentinelMaster: "mymaster",
		}, []time.Duration{5 * time.Second, 5 * time.Second})
		elapsed := time.Since(start)

		if err == nil {
			_ = rdb.Close()
			t.Fatalf("expected context cancellation error, got nil")
		}
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) {
			t.Errorf("expected context error, got: %v", err)
		}
		if elapsed > 2*time.Second {
			t.Errorf("mid-backoff cancellation took too long: %v", elapsed)
		}
	})
}

func TestConnectRedis_TLSAndMalformedURLHandling(t *testing.T) {
	t.Run("malformed rediss URL returns redacted error instead of plaintext fallback", func(t *testing.T) {
		srv := newMockRESPServer(t, false)
		srv.SetMasterRole(0)

		const secret = "SECRET_BAD_URL_PASS_42"
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			URL: fmt.Sprintf("rediss://:%s%%zz@%s/0", secret, srv.addr),
		}, nil)
		if err == nil {
			_ = rdb.Close()
			t.Fatalf("expected error for malformed rediss:// URL, got nil (plaintext downgrade!)")
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error leaked URL password: %v", err)
		}
	})

	t.Run("malformed rediss SentinelAddr returns redacted error", func(t *testing.T) {
		const secret = "SECRET_BAD_SENTINEL_99"
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			SentinelAddrs:  []string{fmt.Sprintf("rediss://:%s%%zz@127.0.0.1:26380", secret)},
			SentinelMaster: "mymaster",
		}, nil)
		if err == nil {
			_ = rdb.Close()
			t.Fatalf("expected error for malformed rediss:// SentinelAddr, got nil")
		}
		if strings.Contains(err.Error(), secret) {
			t.Errorf("error leaked sentinel URL password: %v", err)
		}
	})

	t.Run("rediss SentinelAddr does not downgrade to plaintext", func(t *testing.T) {
		master := newMockRESPServer(t, false)
		master.SetMasterRole(1)

		plainSentinel := newMockRESPServer(t, true)
		plainSentinel.SetSentinelMaster("mymaster", master.host, master.port)

		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()

		rdb, err := connectRedisWithRetries(ctx, RedisConnectConfig{
			SentinelAddrs:  []string{"rediss://" + plainSentinel.addr},
			SentinelMaster: "mymaster",
		}, nil)
		if err == nil {
			_ = rdb.Close()
			t.Fatalf("expected TLS handshake failure against plaintext sentinel, but connection succeeded (plaintext downgrade!)")
		}
	})

	t.Run("rediss on URL preserves standalone TLS and uses unpinned TLS for Sentinel", func(t *testing.T) {
		resolved, err := resolveRedisConnectParams(RedisConnectConfig{
			URL:            "rediss://master.example:26379/1",
			SentinelAddrs:  []string{"sentinel.example:26380"},
			SentinelMaster: "mymaster",
		})
		if err != nil {
			t.Fatalf("resolveRedisConnectParams failed: %v", err)
		}
		if resolved.standaloneTLS == nil {
			t.Fatalf("expected standaloneTLS to be set for rediss:// URL")
		}
		if resolved.failoverTLS == nil {
			t.Fatalf("expected failoverTLS to be set when URL uses rediss://")
		}
		if resolved.failoverTLS.ServerName != "" {
			t.Errorf("expected failoverTLS.ServerName to be empty (unpinned), got %q", resolved.failoverTLS.ServerName)
		}
	})

	t.Run("rediss on SentinelAddrs sets failoverTLS without pinning ServerName", func(t *testing.T) {
		resolved, err := resolveRedisConnectParams(RedisConnectConfig{
			SentinelAddrs:  []string{"rediss://sentinel.example:26380"},
			SentinelMaster: "mymaster",
		})
		if err != nil {
			t.Fatalf("resolveRedisConnectParams failed: %v", err)
		}
		if resolved.failoverTLS == nil {
			t.Fatalf("expected failoverTLS to be set for rediss:// SentinelAddr")
		}
		if resolved.failoverTLS.ServerName != "" {
			t.Errorf("expected failoverTLS.ServerName to be empty, got %q", resolved.failoverTLS.ServerName)
		}
	})
}

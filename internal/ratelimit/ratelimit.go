package ratelimit

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const tokenBucketLua = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local ttlms = tonumber(ARGV[3])
local key = KEYS[1]
local data = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(data[1])
local ts = tonumber(data[2])
if tokens == nil then tokens = burst end
if ts == nil then ts = now end
local elapsed = now - ts
if elapsed < 0 then elapsed = 0 end
tokens = math.min(burst, tokens + elapsed / 1000.0 * rate)
local allowed = 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
end
redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, ttlms)
return allowed
`

type bucket struct {
	tokens float64
	last   time.Time
}

type Limiter struct {
	rdb   *redis.Client
	rate  float64
	burst int
	mu    sync.Mutex
	local map[string]*bucket
}

func New(addr, password string, rate float64, burst int) *Limiter {
	rdb := redis.NewClient(&redis.Options{
		Addr:         addr,
		Password:     password,
		DialTimeout:  500 * time.Millisecond,
		ReadTimeout:  500 * time.Millisecond,
		WriteTimeout: 500 * time.Millisecond,
		MaxRetries:   0,
	})
	return &Limiter{rdb: rdb, rate: rate, burst: burst, local: map[string]*bucket{}}
}

// Allow returns (allowed, fallback). A Redis failure falls back to an
// in-process token bucket; it never bypasses admission when Redis is down.
func (l *Limiter) Allow(ctx context.Context, tenant string) (bool, bool) {
	if l.rate <= 0 {
		return true, false
	}
	n, err := l.rdb.Eval(ctx, tokenBucketLua, []string{"replaygate:rl:" + tenant},
		fmt.Sprintf("%.6f", l.rate), l.burst, 60000).Int()
	if err == nil {
		return n == 1, false
	}
	return l.allowLocal(tenant), true
}

func (l *Limiter) allowLocal(tenant string) bool {
	now := time.Now()
	l.mu.Lock()
	defer l.mu.Unlock()
	b := l.local[tenant]
	if b == nil {
		b = &bucket{tokens: float64(l.burst), last: now}
		l.local[tenant] = b
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * l.rate
		if b.tokens > float64(l.burst) {
			b.tokens = float64(l.burst)
		}
		b.last = now
	}
	if b.tokens >= 1 {
		b.tokens--
		return true
	}
	return false
}

func (l *Limiter) Healthy(ctx context.Context) bool {
	return l.rdb.Ping(ctx).Err() == nil
}

func (l *Limiter) Close() error { return l.rdb.Close() }

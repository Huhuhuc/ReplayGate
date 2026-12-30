package ratelimit

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"
)

func TestAllowRedisTokenBucket(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("TEST_REDIS_ADDR not set")
	}
	l := New(addr, "", 1, 1)
	defer l.Close()
	ctx := context.Background()
	tenant := "test-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	ok, fallback := l.Allow(ctx, tenant)
	if !ok || fallback {
		t.Fatalf("first token: allowed=%v fallback=%v", ok, fallback)
	}
	ok, fallback = l.Allow(ctx, tenant)
	if ok || fallback {
		t.Fatalf("second token should be denied: allowed=%v fallback=%v", ok, fallback)
	}
}

func TestRedisFailureFallsBackToLocalLimiter(t *testing.T) {
	l := New("127.0.0.1:1", "", 1, 1)
	defer l.Close()
	ctx := context.Background()
	ok, fallback := l.Allow(ctx, "isolated-tenant")
	if !ok || !fallback {
		t.Fatalf("fallback first token: allowed=%v fallback=%v", ok, fallback)
	}
	ok, fallback = l.Allow(ctx, "isolated-tenant")
	if ok || !fallback {
		t.Fatalf("fallback second token should be denied: allowed=%v fallback=%v", ok, fallback)
	}
}

package limiter

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// newTestLimiter spins up an in-memory Redis (miniredis) and returns
// a SlidingWindowLimiter pointing at it — no external dependencies needed.
func newTestLimiter(t *testing.T, window time.Duration) (*SlidingWindowLimiter, *miniredis.Miniredis) {
	t.Helper()
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("failed to start miniredis: %v", err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	return NewSlidingWindowLimiter(rdb, window), mr
}

func TestAllowsRequestsUnderLimit(t *testing.T) {
	l, mr := newTestLimiter(t, time.Minute)
	defer mr.Close()

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		res, err := l.Check(ctx, "user:1", "/api/search", 5)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !res.Allowed {
			t.Errorf("request %d should be allowed but was denied", i+1)
		}
	}
}

func TestDeniesRequestsOverLimit(t *testing.T) {
	l, mr := newTestLimiter(t, time.Minute)
	defer mr.Close()

	ctx := context.Background()
	limit := int64(3)

	for i := 0; i < int(limit); i++ {
		res, err := l.Check(ctx, "user:2", "/api/search", limit)
		if err != nil {
			t.Fatalf("unexpected error at request %d: %v", i+1, err)
		}
		if !res.Allowed {
			t.Errorf("request %d should be allowed", i+1)
		}
	}

	// This request should be denied
	res, err := l.Check(ctx, "user:2", "/api/search", limit)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Allowed {
		t.Error("request over limit should be denied but was allowed")
	}
	if res.Remaining != 0 {
		t.Errorf("remaining should be 0 when denied, got %d", res.Remaining)
	}
}

func TestSlidingWindowExpiry(t *testing.T) {
	window := 200 * time.Millisecond
	l, mr := newTestLimiter(t, window)
	defer mr.Close()

	ctx := context.Background()
	limit := int64(2)

	// Fill the window
	for i := 0; i < int(limit); i++ {
		l.Check(ctx, "user:3", "/api/data", limit)
	}

	// Should be denied immediately
	res, _ := l.Check(ctx, "user:3", "/api/data", limit)
	if res.Allowed {
		t.Error("should be denied while window is full")
	}

	// Advance miniredis clock past the window
	mr.FastForward(window + 10*time.Millisecond)

	// Should be allowed again after window expires
	res, err := l.Check(ctx, "user:3", "/api/data", limit)
	if err != nil {
		t.Fatalf("unexpected error after expiry: %v", err)
	}
	if !res.Allowed {
		t.Error("should be allowed after window expires")
	}
}

func TestIsolationBetweenEndpoints(t *testing.T) {
	l, mr := newTestLimiter(t, time.Minute)
	defer mr.Close()

	ctx := context.Background()
	limit := int64(1)

	// Fill limit on endpoint A
	l.Check(ctx, "user:4", "/api/a", limit)

	// Endpoint B should be independent
	res, err := l.Check(ctx, "user:4", "/api/b", limit)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res.Allowed {
		t.Error("endpoint B should be independent from endpoint A")
	}
}

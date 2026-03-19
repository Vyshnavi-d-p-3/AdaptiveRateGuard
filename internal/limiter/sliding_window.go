package limiter

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// SlidingWindowLimiter implements a sliding-window rate limiter backed by
// Redis sorted sets. Each request is stored as a member scored by its
// Unix millisecond timestamp. Expired members are pruned atomically on
// every check, keeping memory bounded to the window size.
//
// Time complexity: O(log N) per operation, where N = requests in window.
// Space complexity: O(N) per key, bounded by the rate limit itself.
type SlidingWindowLimiter struct {
	rdb        *redis.Client
	windowSize time.Duration
}

// NewSlidingWindowLimiter creates a limiter backed by the given Redis client.
func NewSlidingWindowLimiter(rdb *redis.Client, windowSize time.Duration) *SlidingWindowLimiter {
	return &SlidingWindowLimiter{
		rdb:        rdb,
		windowSize: windowSize,
	}
}

// CheckResult holds the outcome of a single rate limit check.
type CheckResult struct {
	Allowed   bool
	Remaining int64
	ResetAt   time.Time
}

// luaScript executes the sliding-window check atomically.
// Steps:
//  1. Remove all members outside the current window (ZREMRANGEBYSCORE)
//  2. Count current members (ZCARD)
//  3. If under limit: add the current request (ZADD) and set TTL
//  4. Return [current_count, allowed (1/0)]
var luaScript = redis.NewScript(`
local key       = KEYS[1]
local now       = tonumber(ARGV[1])
local window_ms = tonumber(ARGV[2])
local limit     = tonumber(ARGV[3])
local req_id    = ARGV[4]

-- Remove expired entries
redis.call('ZREMRANGEBYSCORE', key, 0, now - window_ms)

local count = redis.call('ZCARD', key)

if count < limit then
    redis.call('ZADD', key, now, req_id)
    redis.call('PEXPIRE', key, window_ms)
    return {count + 1, 1}
end

return {count, 0}
`)

// Check evaluates whether a request from clientID to endpoint is within
// the allowed limit. The key is namespaced as "rl:{clientID}:{endpoint}".
func (s *SlidingWindowLimiter) Check(
	ctx context.Context,
	clientID, endpoint string,
	limit int64,
) (CheckResult, error) {
	key := fmt.Sprintf("rl:%s:%s", clientID, endpoint)
	now := time.Now()
	nowMs := now.UnixMilli()
	windowMs := s.windowSize.Milliseconds()

	// Unique request ID: timestamp + nanoseconds for sub-ms uniqueness
	reqID := fmt.Sprintf("%d-%d", nowMs, now.UnixNano())

	result, err := luaScript.Run(
		ctx, s.rdb,
		[]string{key},
		nowMs, windowMs, limit, reqID,
	).Int64Slice()
	if err != nil {
		return CheckResult{}, fmt.Errorf("redis lua script error: %w", err)
	}

	current := result[0]
	allowed := result[1] == 1
	remaining := limit - current
	if remaining < 0 {
		remaining = 0
	}

	return CheckResult{
		Allowed:   allowed,
		Remaining: remaining,
		ResetAt:   now.Add(s.windowSize),
	}, nil
}

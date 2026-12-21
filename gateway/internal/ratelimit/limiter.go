package ratelimit

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// tokenBucketLuaScript performs atomic token replenishment and consumption.

const tokenBucketLuaScript = `
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local data = redis.call("HMGET", key, "tokens", "last_updated")
local tokens = tonumber(data[1])
local last_updated = tonumber(data[2])

if not tokens then
    tokens = capacity
    last_updated = now
else
    local elapsed_seconds = math.max(0, (now - last_updated) / 1000.0)
    tokens = math.min(capacity, tokens + (elapsed_seconds * refill_rate))
    last_updated = now
end

local ttl = math.max(60, math.ceil(2 * (capacity / refill_rate)))

if tokens >= requested then
    tokens = tokens - requested
    redis.call("HMSET", key, "tokens", tokens, "last_updated", last_updated)
    redis.call("EXPIRE", key, ttl)
    return {1, math.floor(tokens), 0}
else
    redis.call("HMSET", key, "tokens", tokens, "last_updated", last_updated)
    redis.call("EXPIRE", key, ttl)
    local missing = requested - tokens
    local retry_after_ms = math.ceil((missing / refill_rate) * 1000)
    return {0, math.floor(tokens), retry_after_ms}
end
`

type TokenBucketLimiter struct {
	client     *redis.Client
	scriptHash string
}

type Result struct {
	Allowed         bool
	RemainingTokens int
	RetryAfter      time.Duration
}

func NewTokenBucketLimiter(ctx context.Context, client *redis.Client) (*TokenBucketLimiter, error) {
	script := redis.NewScript(tokenBucketLuaScript)
	hash, err := script.Load(ctx, client).Result()
	if err != nil {
		return nil, fmt.Errorf("failed to load token bucket lua script: %w", err)
	}
	return &TokenBucketLimiter{
		client:     client,
		scriptHash: hash,
	}, nil
}

func (tbl *TokenBucketLimiter) Allow(ctx context.Context, tenantID string, ratePerSec, burstLimit int) (Result, error) {
	if ratePerSec <= 0 {
		ratePerSec = 50
	}
	if burstLimit <= 0 {
		burstLimit = ratePerSec * 2
	}

	key := fmt.Sprintf("ratelimit:tenant:%s", tenantID)
	nowMs := time.Now().UnixNano() / int64(time.Millisecond)

	res, err := tbl.client.EvalSha(ctx, tbl.scriptHash, []string{key}, burstLimit, ratePerSec, nowMs, 1).Result()
	if err != nil {
		script := redis.NewScript(tokenBucketLuaScript)
		res, err = script.Run(ctx, tbl.client, []string{key}, burstLimit, ratePerSec, nowMs, 1).Result()
		if err != nil {
			return Result{Allowed: false}, fmt.Errorf("rate limit evaluation failed: %w", err)
		}
	}

	values, ok := res.([]interface{})
	if !ok || len(values) < 3 {
		return Result{Allowed: false}, fmt.Errorf("unexpected lua return format: %v", res)
	}

	allowed := values[0].(int64) == 1
	remaining := int(values[1].(int64))
	retryAfterMs := values[2].(int64)

	return Result{
		Allowed:         allowed,
		RemainingTokens: remaining,
		RetryAfter:      time.Duration(retryAfterMs) * time.Millisecond,
	}, nil
}

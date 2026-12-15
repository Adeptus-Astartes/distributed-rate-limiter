#!lua name=ratelimit

local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + tonumber(t[2]) / 1000
end

-- All functions return {allowed, remaining, reset_after_ms, retry_after_ms}.
-- KEYS[1] counter key
-- ARGV[1] limit, ARGV[2] window in ms, ARGV[3] hits
local function fixed_window(keys, args)
  local key = keys[1]
  local limit = tonumber(args[1])
  local window = tonumber(args[2])
  local hits = tonumber(args[3])

  local count = tonumber(redis.call('GET', key) or '0')
  local pttl = redis.call('PTTL', key)
  local reset = pttl > 0 and pttl or window

  if count + hits > limit then
    return {0, math.max(limit - count, 0), reset, reset}
  end

  local remaining = limit - redis.call('INCRBY', key, hits)
  if pttl <= 0 then
    redis.call('PEXPIRE', key, window)
  end
  return {1, remaining, reset, 0}
end

-- Token bucket: the bucket holds up to `capacity` tokens and refills
-- continuously at rate/period tokens per ms. Each request takes `hits` tokens.
-- Refill is computed lazily from the elapsed time since the last update,
-- so no background job is needed.
-- KEYS[1] hash with fields `tokens` and `ts` (last update, ms)
-- ARGV[1] rate, ARGV[2] period in ms, ARGV[3] capacity (burst), ARGV[4] hits
local function token_bucket(keys, args)
  local key = keys[1]
  local rate = tonumber(args[1])
  local period = tonumber(args[2])
  local capacity = tonumber(args[3])
  local hits = tonumber(args[4])

  local now = now_ms()
  local per_ms = rate / period
  local state = redis.call('HMGET', key, 'tokens', 'ts')
  local tokens = tonumber(state[1]) or capacity
  local ts = tonumber(state[2]) or now

  tokens = math.min(capacity, tokens + math.max(0, now - ts) * per_ms)

  if tokens < hits then
    local reset = math.ceil((capacity - tokens) / per_ms)
    local retry = math.ceil((hits - tokens) / per_ms)
    return {0, math.floor(tokens), reset, retry}
  end

  tokens = tokens - hits
  local reset = math.ceil((capacity - tokens) / per_ms)
  redis.call('HSET', key, 'tokens', tokens, 'ts', now)
  redis.call('PEXPIRE', key, math.max(reset, 1))
  return {1, math.floor(tokens), reset, 0}
end

redis.register_function('rl_fixed_window', fixed_window)
redis.register_function('rl_token_bucket', token_bucket)

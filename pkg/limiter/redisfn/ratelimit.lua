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

-- GCRA Generic Cell Rate Algorithm: instead of counting, store a single
-- timestamp, the theoretical arrival time (TAT) at which the key would be
-- fully "paid off" if requests arrived exactly at the allowed rate.
-- Each request pushes TAT forward by one emission interval (period/rate).
-- A request is allowed while TAT stays within `burst` intervals of now.
-- Same behaviour as a token bucket, but only one number per key and no refill math.

-- KEYS[1] string holding TAT in ms
-- ARGV[1] rate, ARGV[2] period in ms, ARGV[3] burst, ARGV[4] hits
local function gcra(keys, args)
  local key = keys[1]
  local rate = tonumber(args[1])
  local period = tonumber(args[2])
  local burst = tonumber(args[3])
  local hits = tonumber(args[4])

  local now = now_ms()
  -- Time one request "costs", e.g. 100 req/min -> 600 ms.
  local interval = period / rate
  -- How far ahead of now TAT may run; this is what allows a burst.
  local tolerance = interval * burst
  -- A TAT in the past means the key is idle and fully replenished.
  local tat = math.max(tonumber(redis.call('GET', key)) or now, now)
  local new_tat = tat + hits * interval
  -- Earliest moment this request would fit within the tolerance.
  local allow_at = new_tat - tolerance

  -- Denied: TAT is left unchanged, so a denied request costs nothing.
  if now < allow_at then
    local remaining = math.max(math.floor((tolerance - (tat - now)) / interval), 0)
    return {0, remaining, math.ceil(tat - now), math.ceil(allow_at - now)}
  end

  -- Key expires exactly when TAT is reached, i.e. when the limit is fully reset.
  local reset = math.ceil(new_tat - now)
  redis.call('SET', key, new_tat, 'PX', math.max(reset, 1))
  return {1, math.floor((now - allow_at) / interval), reset, 0}
end

-- Sliding window log: keeps the timestamp of every allowed request in a
-- sorted set and counts those inside the last `window` ms. Exact, with no
-- boundary bursts, but memory grows with the limit (one entry per request).
-- KEYS[1] sorted set, score = request time in ms
-- ARGV[1] limit, ARGV[2] window in ms, ARGV[3] hits
local function sliding_window_log(keys, args)
  local key = keys[1]
  local limit = tonumber(args[1])
  local window = tonumber(args[2])
  local hits = tonumber(args[3])

  local now = now_ms()
  redis.call('ZREMRANGEBYSCORE', key, '-inf', now - window)
  local count = redis.call('ZCARD', key)

  if count + hits > limit then
    -- The request fits once enough of the oldest entries have aged out.
    local idx = count + hits - limit - 1
    local blocker = redis.call('ZRANGE', key, idx, idx, 'WITHSCORES')
    local newest = redis.call('ZRANGE', key, -1, -1, 'WITHSCORES')
    local retry = math.ceil(tonumber(blocker[2]) + window - now)
    local reset = math.ceil(tonumber(newest[2]) + window - now)
    return {0, math.max(limit - count, 0), reset, math.max(retry, 1)}
  end

  -- Members must be unique; count grows within one timestamp, so
  -- (now, count + i) never repeats.
  for i = 1, hits do
    redis.call('ZADD', key, now, string.format('%.3f-%d', now, count + i))
  end
  redis.call('PEXPIRE', key, window)
  return {1, limit - count - hits, window, 0}
end

-- Sliding window counter: approximates a sliding window from two fixed
-- window counters. The previous window's count is weighted by how much of
-- it still overlaps the sliding window:
--   estimate = previous * (1 - elapsed_fraction) + current
-- Constant memory (two numbers) with accuracy close to the log version.
-- KEYS[1] hash, field = window index, value = count
-- ARGV[1] limit, ARGV[2] window in ms, ARGV[3] hits
local function sliding_window_counter(keys, args)
  local key = keys[1]
  local limit = tonumber(args[1])
  local window = tonumber(args[2])
  local hits = tonumber(args[3])

  local now = now_ms()
  local cur = math.floor(now / window)
  local elapsed = (now % window) / window
  local counts = redis.call('HMGET', key, tostring(cur), tostring(cur - 1))
  local cur_count = tonumber(counts[1]) or 0
  local prev_count = tonumber(counts[2]) or 0
  local estimate = prev_count * (1 - elapsed) + cur_count

  if estimate + hits > limit then
    local wait
    local room = limit - hits - cur_count
    if room >= 0 and prev_count > 0 then
      -- Fits later in this window, once the previous window's weight drops enough.
      wait = (1 - room / prev_count) - elapsed
    else
      -- Must wait for the next window, where the current count becomes "previous".
      wait = (1 - elapsed) + math.max(1 - (limit - hits) / cur_count, 0)
    end
    local reset = cur_count > 0 and (2 - elapsed) or (1 - elapsed)
    return {0, math.max(math.floor(limit - estimate), 0),
      math.ceil(reset * window), math.max(math.ceil(wait * window), 1)}
  end

  redis.call('HINCRBY', key, tostring(cur), hits)
  redis.call('HDEL', key, tostring(cur - 2))
  redis.call('PEXPIRE', key, 2 * window)
  return {1, math.floor(limit - estimate - hits), math.ceil((2 - elapsed) * window), 0}
end

redis.register_function('rl_fixed_window', fixed_window)
redis.register_function('rl_token_bucket', token_bucket)
redis.register_function('rl_gcra', gcra)
redis.register_function('rl_sliding_window_log', sliding_window_log)
redis.register_function('rl_sliding_window_counter', sliding_window_counter)

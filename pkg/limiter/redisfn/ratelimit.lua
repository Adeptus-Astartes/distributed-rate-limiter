#!lua name=ratelimit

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

redis.register_function('rl_fixed_window', fixed_window)

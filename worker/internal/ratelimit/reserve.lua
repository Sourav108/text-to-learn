-- Reserve the next call slot of a one-token bucket.
-- KEYS[1]  the bucket: the time (ms, Redis clock) at which the next slot is free
-- ARGV[1]  refill period in ms (one slot per period)
-- ARGV[2]  the longest the caller can wait, in ms
-- Returns {reserved (1/0), ms to wait}. Not reserved when the wait exceeds ARGV[2].
local period = tonumber(ARGV[1])
local max_wait = tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local next_free = tonumber(redis.call('GET', KEYS[1]) or '0')
local slot = math.max(now, next_free)
local wait = slot - now
if wait > max_wait then
  return {0, wait}
end
redis.call('SET', KEYS[1], tostring(slot + period), 'PX', wait + period + 1000)
return {1, wait}

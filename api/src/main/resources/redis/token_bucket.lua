-- Token bucket: take one token if available.
-- KEYS[1]  the bucket (a hash: tokens, ts)
-- ARGV[1]  capacity (burst)
-- ARGV[2]  refill period in milliseconds per token
-- Returns {allowed (1/0), milliseconds until a token is available (0 if allowed)}.
-- Uses the Redis server clock, so API replicas with skewed clocks share one bucket correctly.
local capacity = tonumber(ARGV[1])
local period = tonumber(ARGV[2])
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts = tonumber(state[2])
if tokens == nil or ts == nil then
  tokens, ts = capacity, now
end
if now > ts then
  tokens = math.min(capacity, tokens + (now - ts) / period)
  ts = now
end
local allowed, wait = 0, 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  wait = math.ceil((1 - tokens) * period)
end
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(ts))
-- Expire once it would be full again: an idle user costs no memory.
redis.call('PEXPIRE', KEYS[1], math.ceil((capacity - tokens) * period) + 1000)
return {allowed, wait}

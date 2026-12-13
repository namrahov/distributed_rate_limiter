-- Token bucket. Runs atomically. The bucket holds up to `capacity` tokens and refills continuously at
-- `limit` tokens per `window`; each request takes one. A caller who was quiet can therefore send `capacity` requests
-- at once (a burst), then only as fast as the bucket refills.
--
-- KEYS[1]  hash {tokens, ts}: tokens left (fractional) and when that was computed (ms)
-- ARGV[1]  capacity (burst size)
-- ARGV[2]  limit: tokens added per window
-- ARGV[3]  window length in ms
-- ARGV[4]  deadline: app time in ms after which the caller no longer waits for the answer
-- returns  {allowed (1/0), tokens used (capacity - whole tokens left), ms until a token is available (0 if allowed)},
--          or {-1, Redis time} when started after the deadline
--
-- O(1) memory per caller, like a fixed window, but no boundary: refilling is continuous. Not a strict rolling limit:
-- in any `window`, up to capacity + limit requests can pass (a full bucket plus everything refilled meanwhile).

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local capacity = tonumber(ARGV[1])
local rate = tonumber(ARGV[2]) / tonumber(ARGV[3])

if now > tonumber(ARGV[4]) then
    return {-1, now}
end

-- Nothing is stored between requests but the last state: the refill since then is computed, not scheduled.
local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1]) or capacity
local ts = tonumber(state[2]) or now
tokens = math.min(capacity, tokens + math.max(0, now - ts) * rate)

if tokens < 1 then
    -- Not stored: the state written by the last accepted request still yields the same tokens at any later time.
    return {0, capacity - math.floor(tokens), math.ceil((1 - tokens) / rate)}
end

tokens = tokens - 1
redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', now)
-- Once the bucket would be full again, the key says nothing a missing key would not: let it expire.
redis.call('PEXPIRE', KEYS[1], math.max(1, math.ceil((capacity - tokens) / rate)))
return {1, capacity - math.floor(tokens), 0}

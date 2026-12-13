-- DYNAMIC global quota: spends one token of the budget this region took from the coordinator. Runs in the region's
-- own Redis, so a request that finds a token pays no cross-region round trip.
--
-- KEYS[1]  budget: tokens the region took from the coordinator for this window and has not spent yet
-- KEYS[2]  spent: requests this region allowed in this window (the STATIC-share fallback reads it too)
-- KEYS[3]  exhausted: set while the coordinator has no tokens left for this window
-- ARGV[1]  deadline: app time in ms after which the caller no longer waits for the answer
-- returns  {1, spent, 0}            allowed
--          {0, spent, ms}           rejected: the global quota is used up for the next `ms`
--          {2, spent, 0}            budget empty: ask the coordinator for more
--          {-1, Redis time}         started after the deadline, changed nothing
--
-- The keys share one {hash tag}: in a Redis Cluster a script may only touch keys of a single slot.

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
if now > tonumber(ARGV[1]) then
    return {-1, now}
end

local spent = tonumber(redis.call('GET', KEYS[2]) or '0')
local budget = tonumber(redis.call('GET', KEYS[1]) or '0')
if budget > 0 then
    redis.call('DECR', KEYS[1])
    spent = redis.call('INCR', KEYS[2])
    if spent == 1 then
        -- Same lifetime as the budget: both belong to the coordinator's current window.
        redis.call('PEXPIRE', KEYS[2], math.max(1, redis.call('PTTL', KEYS[1])))
    end
    return {1, spent, 0}
end

-- Remembered from the coordinator's last answer: asking again before the window ends would only cost a round trip.
local exhaustedFor = redis.call('PTTL', KEYS[3])
if exhaustedFor > 0 then
    return {0, spent, exhaustedFor}
end
return {2, spent, 0}

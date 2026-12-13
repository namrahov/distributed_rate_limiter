-- Fixed window counter. Runs atomically: no other command touches the key between the check and the update.
--
-- KEYS[1]  counter of the caller's current window
-- ARGV[1]  window length in ms
-- ARGV[2]  limit
-- ARGV[3]  deadline: app time in ms after which the caller no longer waits for the answer
-- returns  {allowed (1/0), count, ms until the window ends}, or {-1, Redis time} when started after the deadline
--
-- Why a script and not INCR + EXPIRE from Java: two separate calls leave a gap. If the app dies after INCR, the key
-- has no TTL and the caller stays blocked forever. Here the counter and its expiry are created in one step.
--
-- Time comes from Redis, not from the app: every instance sees the same clock, so windows start and end at the same
-- moment no matter how far the instances' clocks drift apart.
--
-- The key carries no window number (rate_limit:...:window:29432160). Instead the key expires exactly at the end of
-- the window, so the next request after the boundary starts a fresh counter. Same behaviour, and the script only
-- touches the key it was given, which a Redis Cluster requires.

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])

-- Sent before a Redis stall and run only now: the caller timed out and answered without us. Counting it would
-- spend quota on a request that was refused or limited locally.
if now > tonumber(ARGV[3]) then
    return {-1, now}
end

local count = tonumber(redis.call('GET', KEYS[1]) or '0')
if count >= limit then
    -- Rejected requests are not counted: a client hammering the API does not push its own reset further away.
    return {0, count, redis.call('PTTL', KEYS[1])}
end

count = redis.call('INCR', KEYS[1])
if count == 1 then
    -- Windows are aligned to the clock (e.g. 12:00:00.000 - 12:00:59.999 for 60 s).
    redis.call('PEXPIREAT', KEYS[1], now - (now % window) + window)
end
return {1, count, redis.call('PTTL', KEYS[1])}

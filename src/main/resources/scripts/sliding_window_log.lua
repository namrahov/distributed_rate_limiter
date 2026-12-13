-- Sliding window log. Runs atomically, so two instances can never both see count = limit - 1 and both add.
--
-- KEYS[1]  sorted set of the caller's accepted requests: member = unique request id, score = arrival time in ms
-- ARGV[1]  window length in ms
-- ARGV[2]  limit (>= 1)
-- ARGV[3]  unique request id
-- ARGV[4]  deadline: app time in ms after which the caller no longer waits for the answer
-- returns  {allowed (1/0), count, ms until a request would be allowed again (0 when allowed)},
--          or {-1, Redis time} when started after the deadline
--
-- The window is (now - window, now]: whatever the moment, exactly the requests of the last `window` ms are counted,
-- so there is no boundary where twice the limit can pass.

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])

-- Sent before a Redis stall and run only now: the caller timed out and answered without us. Counting it would
-- spend quota on a request that was refused or limited locally.
if now > tonumber(ARGV[4]) then
    return {-1, now}
end

-- The key's TTL would only delete the whole log once the caller goes quiet; entries that have slid out of the window
-- while the caller is still active must be removed one by one.
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - window)

local count = redis.call('ZCARD', KEYS[1])
if count >= limit then
    -- The caller may send again once enough old entries have left the window to bring the count below the limit:
    -- when entry number (count - limit), oldest first, expires. With count == limit that is simply the oldest one;
    -- count > limit happens after the limit was lowered.
    local entry = redis.call('ZRANGE', KEYS[1], count - limit, count - limit, 'WITHSCORES')
    return {0, count, tonumber(entry[2]) + window - now}
end

-- Members must be unique: two requests in the same millisecond with the same member would be stored once.
redis.call('ZADD', KEYS[1], now, ARGV[3])
-- Refreshed on every accepted request; when it fires, every entry in the log is older than the window.
redis.call('PEXPIRE', KEYS[1], window)
return {1, count + 1, 0}

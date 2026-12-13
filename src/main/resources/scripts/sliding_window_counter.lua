-- Sliding window counter. Runs atomically. Approximates a sliding window from two fixed-window counters: the current
-- window's count plus the previous window's, weighted by how much of the previous window still overlaps the last
-- `window` ms:
--
--     estimate = current + previous * (1 - elapsed / window)
--
-- O(1) memory per caller (two numbers) instead of one entry per request. The price: it assumes the previous
-- window's requests were spread evenly. If they all came at its end, the estimate is too low and more than `limit`
-- requests pass within one rolling window (up to almost 2x); if they came early, it is too high and rejects too soon.
--
-- KEYS[1]  hash {start, curr, prev}: start of the current window (ms), its count, the previous window's count
-- ARGV[1]  window length in ms
-- ARGV[2]  limit
-- ARGV[3]  deadline: app time in ms after which the caller no longer waits for the answer
-- returns  {allowed (1/0), estimated count (with this request if allowed), ms to wait (0 if allowed)},
--          or {-1, Redis time} when started after the deadline
--
-- One key holding both counters (not one key per window): the window number depends on Redis's clock, which the
-- caller cannot know when it declares the keys, and a script may only touch the keys it was given.

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
local window = tonumber(ARGV[1])
local limit = tonumber(ARGV[2])

if now > tonumber(ARGV[3]) then
    return {-1, now}
end

local start = now - (now % window)
local state = redis.call('HMGET', KEYS[1], 'start', 'curr', 'prev')
local storedStart = tonumber(state[1])
local curr = tonumber(state[2]) or 0
local prev = tonumber(state[3]) or 0
if storedStart ~= start then
    -- A new window began: the current count becomes the previous one, or zero if a whole window went by in silence.
    if storedStart == start - window then
        prev = curr
    else
        prev = 0
    end
    curr = 0
end

local elapsed = (now - start) / window
local estimate = curr + prev * (1 - elapsed)
if estimate + 1 > limit then
    -- When does the estimate drop enough? Within this window if the current count leaves room, as the previous
    -- window's weight shrinks; otherwise in the next one, where today's count becomes the shrinking part.
    local readyAt
    if curr + 1 <= limit then
        readyAt = start + (1 - (limit - 1 - curr) / prev) * window
    else
        readyAt = start + window + (1 - (limit - 1) / curr) * window
    end
    return {0, math.floor(estimate), math.max(1, math.ceil(readyAt - now))}
end

curr = curr + 1
redis.call('HSET', KEYS[1], 'start', start, 'curr', curr, 'prev', prev)
-- Needed until the next window has used it as `prev`.
redis.call('PEXPIRE', KEYS[1], start + 2 * window - now)
return {1, math.floor(estimate + 1), 0}

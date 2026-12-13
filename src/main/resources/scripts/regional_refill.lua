-- DYNAMIC global quota: adds the tokens the coordinator just granted to this region's budget.
--
-- KEYS[1]  budget (see regional_take.lua)
-- KEYS[2]  exhausted marker
-- ARGV[1]  tokens granted
-- ARGV[2]  ms until the coordinator's window ends: the tokens are worthless after that
-- ARGV[3]  1 if the coordinator gave out its last tokens for this window
-- returns  the budget after the refill
--
-- No deadline check: the tokens are already counted in the coordinator. Adding them late is better than losing them.
-- Not atomic with the grant (two different Redis servers): if the app dies in between, the tokens are lost. That
-- only lets fewer requests through, never more.

local granted = tonumber(ARGV[1])
local ttl = math.max(1, tonumber(ARGV[2]))
if granted > 0 then
    redis.call('INCRBY', KEYS[1], granted)
    redis.call('PEXPIRE', KEYS[1], ttl)
end
if ARGV[3] == '1' then
    redis.call('SET', KEYS[2], '1', 'PX', ttl)
end
return tonumber(redis.call('GET', KEYS[1]) or '0')

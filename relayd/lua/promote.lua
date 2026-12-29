-- Move delayed (retry-after-backoff) jobs whose time has come to ready.
-- KEYS[1]=delayed KEYS[2]=ready ARGV[1]=job key prefix ARGV[2]=limit
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now_ms, 'LIMIT', 0, tonumber(ARGV[2]))
local n = 0
for _, id in ipairs(due) do
  redis.call('ZREM', KEYS[1], id)
  local priority = redis.call('HGET', ARGV[1] .. id, 'priority')
  if priority then
    local score = (9 - tonumber(priority)) * 1e13 + now_ms
    redis.call('ZADD', KEYS[2], string.format('%.0f', score), id)
    n = n + 1
  end
end
return n

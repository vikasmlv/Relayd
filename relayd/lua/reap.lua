-- Visibility-timeout expiry: inflight jobs whose deadline passed (worker
-- crashed / hung / lost heartbeats) go back to ready, or to the DLQ when
-- they already used all attempts (poison-pill protection).
-- Returns a list of {job_id, 'requeued'|'dead', attempts}.
-- KEYS[1]=inflight KEYS[2]=ready KEYS[3]=dlq
-- ARGV[1]=job key prefix ARGV[2]=limit
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local expired = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', now_ms, 'LIMIT', 0, tonumber(ARGV[2]))
local out = {}
for _, id in ipairs(expired) do
  local jobkey = ARGV[1] .. id
  redis.call('ZREM', KEYS[1], id)
  if redis.call('EXISTS', jobkey) == 1 then
    local attempts = tonumber(redis.call('HGET', jobkey, 'attempts'))
    local max_retries = tonumber(redis.call('HGET', jobkey, 'max_retries'))
    local priority = tonumber(redis.call('HGET', jobkey, 'priority'))
    redis.call('HSET', jobkey, 'lease', '')
    if attempts > max_retries then
      redis.call('ZADD', KEYS[3], string.format('%.0f', now_ms), id)
      out[#out + 1] = {id, 'dead', tostring(attempts)}
    else
      local score = (9 - priority) * 1e13 + now_ms
      redis.call('ZADD', KEYS[2], string.format('%.0f', score), id)
      out[#out + 1] = {id, 'requeued', tostring(attempts)}
    end
  end
end
return out

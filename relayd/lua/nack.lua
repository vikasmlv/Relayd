-- Job failed. attempts > max_retries  => dead-letter queue
--             otherwise               => delayed (retry after backoff)
-- Returns 'stale' | 'retry' | 'dead'.
-- KEYS[1]=inflight KEYS[2]=delayed KEYS[3]=dlq
-- ARGV[1]=job key prefix ARGV[2]=job_id ARGV[3]=token ARGV[4]=delay_ms
local jobkey = ARGV[1] .. ARGV[2]
if redis.call('HGET', jobkey, 'lease') ~= ARGV[3] then
  return 'stale'
end
local attempts = tonumber(redis.call('HGET', jobkey, 'attempts'))
local max_retries = tonumber(redis.call('HGET', jobkey, 'max_retries'))
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
redis.call('ZREM', KEYS[1], ARGV[2])
redis.call('HSET', jobkey, 'lease', '')
if attempts > max_retries then
  redis.call('ZADD', KEYS[3], string.format('%.0f', now_ms), ARGV[2])
  return 'dead'
end
redis.call('ZADD', KEYS[2], string.format('%.0f', now_ms + tonumber(ARGV[4])), ARGV[2])
return 'retry'

-- Atomically pop up to N jobs and make them invisible (move to inflight).
-- Because pop + inflight + lease happen in ONE script, two workers can never
-- receive the same job.
-- KEYS[1]=ready KEYS[2]=inflight KEYS[3]=lease sequence counter
-- ARGV[1]=job key prefix ARGV[2]=visibility_ms ARGV[3]=count ARGV[4]=worker_id
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local deadline = now_ms + tonumber(ARGV[2])
local want = tonumber(ARGV[3])
local out = {}
while #out < want do
  local popped = redis.call('ZPOPMIN', KEYS[1], 1)
  if #popped == 0 then break end
  local id = popped[1]
  local jobkey = ARGV[1] .. id
  if redis.call('EXISTS', jobkey) == 1 then
    local attempts = redis.call('HINCRBY', jobkey, 'attempts', 1)
    -- monotonically increasing lease id = fencing token
    local token = tostring(redis.call('INCR', KEYS[3]))
    redis.call('HSET', jobkey, 'lease', token, 'worker', ARGV[4])
    redis.call('ZADD', KEYS[2], string.format('%.0f', deadline), id)
    local f = redis.call('HMGET', jobkey, 'payload', 'type', 'priority', 'max_retries')
    out[#out + 1] = {id, token, tostring(attempts), f[1], f[2], f[3], f[4]}
  end
end
return out

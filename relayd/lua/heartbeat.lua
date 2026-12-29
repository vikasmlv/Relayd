-- Extend the visibility deadline, but ONLY if the caller still owns the
-- lease (token matches) and the job is still inflight.
-- KEYS[1]=inflight
-- ARGV[1]=job key prefix ARGV[2]=visibility_ms ARGV[3..]= id, token pairs
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local deadline = string.format('%.0f', now_ms + tonumber(ARGV[2]))
local res = {}
for i = 3, #ARGV, 2 do
  local id, token = ARGV[i], ARGV[i + 1]
  if redis.call('HGET', ARGV[1] .. id, 'lease') == token
     and redis.call('ZSCORE', KEYS[1], id) then
    redis.call('ZADD', KEYS[1], 'XX', deadline, id)
    res[#res + 1] = 1
  else
    res[#res + 1] = 0
  end
end
return res

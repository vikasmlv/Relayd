-- Job finished successfully. Rejected if the lease token is stale
-- (job was reaped and given to someone else).
-- KEYS[1]=inflight ARGV[1]=job key prefix ARGV[2]=job_id ARGV[3]=token
local jobkey = ARGV[1] .. ARGV[2]
if redis.call('HGET', jobkey, 'lease') ~= ARGV[3] then
  return 0
end
redis.call('ZREM', KEYS[1], ARGV[2])
redis.call('DEL', jobkey)
return 1

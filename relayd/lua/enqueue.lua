-- Idempotent enqueue. Safe to call twice for the same job id (API retry,
-- reconciler). Returns 1 if the job was added, 0 if it already exists in
-- ANY of ready/delayed/inflight/dlq.
-- KEYS[1]=ready KEYS[2]=delayed KEYS[3]=inflight KEYS[4]=dlq
-- ARGV[1]=job key prefix  ARGV[2]=job_id  ARGV[3]=priority(0-9)
-- ARGV[4]=max_retries     ARGV[5]=payload(json)  ARGV[6]=attempts so far
-- ARGV[7]=job type
local id = ARGV[2]
if redis.call('ZSCORE', KEYS[1], id) or redis.call('ZSCORE', KEYS[2], id)
   or redis.call('ZSCORE', KEYS[3], id) or redis.call('ZSCORE', KEYS[4], id) then
  return 0
end
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local priority = tonumber(ARGV[3])
redis.call('HSET', ARGV[1] .. id,
  'payload', ARGV[5], 'type', ARGV[7], 'priority', ARGV[3],
  'max_retries', ARGV[4], 'attempts', ARGV[6], 'lease', '')
-- lower score pops first: higher priority => smaller (9 - priority) bucket,
-- then FIFO by enqueue time inside the bucket.
local score = (9 - priority) * 1e13 + now_ms
redis.call('ZADD', KEYS[1], string.format('%.0f', score), id)
return 1

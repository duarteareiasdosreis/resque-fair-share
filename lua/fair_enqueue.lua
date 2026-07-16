-- fair_enqueue.lua
--
-- Atomically routes a job into its partition sub-queue and registers the
-- partition in the priority ZSET (scored by in_flight count).
--
-- KEYS[1] = sub-queue key (e.g. "resque:fair_share:default:sub:42")
-- KEYS[2] = partitions ZSET (e.g. "resque:fair_share:default:partitions")
--
-- ARGV[1] = job JSON payload
-- ARGV[2] = partition value (string)

redis.call("RPUSH", KEYS[1], ARGV[1])

-- NX: only add if not already a member (preserves current score for active partitions)
redis.call("ZADD", KEYS[2], "NX", 0, ARGV[2])

return 1

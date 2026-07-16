-- fair_enqueue.lua
--
-- Atomically routes a job into its partition sub-queue and registers the
-- partition as active. Called from the after_enqueue hook after Ruby has
-- resolved the partition value.
--
-- KEYS[1] = sub-queue key (e.g. "resque:fair_share:default:sub:42")
-- KEYS[2] = partitions registry SET (e.g. "resque:fair_share:default:partitions")
--
-- ARGV[1] = job JSON payload (the same string Resque pushed to the main queue)
-- ARGV[2] = partition value (string, for SADD to the registry)

redis.call("RPUSH", KEYS[1], ARGV[1])
redis.call("SADD", KEYS[2], ARGV[2])

return 1

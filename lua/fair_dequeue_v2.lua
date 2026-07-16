-- fair_dequeue_v2.lua
--
-- Per-partition sub-queue dequeue with O(log k) partition selection via ZSET.
-- The partitions ZSET is scored by in_flight count, so the member with the
-- lowest score is always the most underserved partition.
--
-- KEYS[1] = partitions ZSET (e.g. "resque:fair_share:default:partitions")
-- KEYS[2] = main queue LIST (e.g. "resque:queue:default")
--
-- ARGV[1] = sub-queue key prefix (e.g. "resque:fair_share:default:sub:")
-- ARGV[2] = max_in_flight (number as string, 0 = no limit)

local sub_prefix = ARGV[1]
local max_in_flight = tonumber(ARGV[2])

-- Step 1: Find eligible partitions starting from the lowest score.
-- ZRANGEBYSCORE returns members scored between min and max, ordered by score.
-- We ask for a small batch and check eligibility.
local max_score = "inf"
if max_in_flight > 0 then
    max_score = tostring(max_in_flight - 1)
end

local candidates = redis.call("ZRANGEBYSCORE", KEYS[1], 0, max_score, "LIMIT", 0, 1)

if #candidates == 0 then
    return nil
end

local best_partition = candidates[1]

-- Step 2: LPOP from the best partition's sub-queue
local sub_key = sub_prefix .. best_partition
local item = redis.call("LPOP", sub_key)

if item == nil then
    -- Stale ZSET entry (sub-queue already drained)
    redis.call("ZREM", KEYS[1], best_partition)
    return nil
end

-- Step 3: Remove from main queue for consistency
redis.call("LREM", KEYS[2], 1, item)

-- Step 4: Clean up ZSET if sub-queue is now empty
if redis.call("LLEN", sub_key) == 0 then
    redis.call("ZREM", KEYS[1], best_partition)
end

return item

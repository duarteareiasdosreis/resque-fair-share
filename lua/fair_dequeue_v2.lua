-- fair_dequeue_v2.lua
--
-- Per-partition sub-queue dequeue strategy. Instead of scanning the main queue
-- and doing JSON decode per item, this script:
-- 1. Reads the set of active partitions
-- 2. Finds the partition with the lowest in-flight count
-- 3. LPOPs from that partition's sub-queue (O(1))
-- 4. LREMs from the main queue to keep it in sync
--
-- KEYS[1] = partitions registry SET (e.g. "resque:fair_share:default:partitions")
-- KEYS[2] = main queue LIST (e.g. "resque:queue:default")
--
-- ARGV[1] = sub-queue key prefix (e.g. "resque:fair_share:default:sub:")
-- ARGV[2] = in-flight key prefix (e.g. "resque:fair_share:default:")
-- ARGV[3] = max_in_flight (number as string, 0 = no limit)

local sub_prefix = ARGV[1]
local in_flight_prefix = ARGV[2]
local max_in_flight = tonumber(ARGV[3])

-- Step 1: Get all active partitions
local partitions = redis.call("SMEMBERS", KEYS[1])
if #partitions == 0 then
    return nil
end

-- Step 2: Find the partition with the lowest in-flight count
local best_partition = nil
local best_score = nil

for _, p in ipairs(partitions) do
    local in_flight_key = in_flight_prefix .. p .. ":in_flight"
    local in_flight = tonumber(redis.call("GET", in_flight_key)) or 0

    if max_in_flight == 0 or in_flight < max_in_flight then
        if best_score == nil or in_flight < best_score then
            best_score = in_flight
            best_partition = p
        end

        if best_score == 0 then
            break
        end
    end
end

-- All partitions saturated
if best_partition == nil then
    return nil
end

-- Step 3: LPOP from the best partition's sub-queue
local sub_key = sub_prefix .. best_partition
local item = redis.call("LPOP", sub_key)

if item == nil then
    -- Stale registry entry (sub-queue already drained by another worker)
    redis.call("SREM", KEYS[1], best_partition)
    return nil
end

-- Step 4: Remove from main queue to keep it in sync
redis.call("LREM", KEYS[2], 1, item)

-- Step 5: Clean up registry if sub-queue is now empty
if redis.call("LLEN", sub_key) == 0 then
    redis.call("SREM", KEYS[1], best_partition)
end

return item

-- ============================================================================
-- fair_dequeue.lua
-- ============================================================================
--
-- PURPOSE:
-- Instead of Resque's default behavior (LPOP = always take the oldest job),
-- this script picks the "fairest" job from the front of the queue.
--
-- WHAT "FAIR" MEANS HERE:
-- We want to give every partition (tenant/account) a roughly equal share of
-- worker time. If tenant A has 10 jobs running and tenant B has 0 jobs running,
-- we should pick tenant B's job next, even if tenant A's jobs were enqueued first.
--
-- THE ALGORITHM:
-- 1. Look at the first N jobs in the queue (the "scan window")
-- 2. For each job, check how many jobs that partition already has running (in_flight)
-- 3. Pick the job whose partition has the LOWEST in_flight count
-- 4. Remove that job from the queue and return it
--
-- This means:
-- - Partitions with fewer running jobs get priority (they're underserved)
-- - Partitions at their max_in_flight limit are skipped entirely
-- - On a tie, the job closest to the front of the queue wins (natural FIFO)
-- - If all partitions in the scan window are at max, return nil (nothing to do)
--
-- WHY A LUA SCRIPT:
-- This needs to be atomic. Between reading the queue and removing the chosen job,
-- no other worker should be able to grab the same job. Redis executes Lua scripts
-- as a single atomic operation, so no race conditions.
--
-- ============================================================================
-- INPUTS
-- ============================================================================
--
-- KEYS[1] = The Redis key for the queue list
--           e.g. "resque:queue:default"
--           This is a Redis LIST where each element is a JSON-encoded job payload
--           like: {"class":"ProcessRecords","args":[{"tenant_id":42,"data":"..."}]}
--
-- ARGV[1] = scan_size (number, as string)
--           How many items to examine from the front of the queue.
--           Larger = fairer decisions but more CPU per dequeue.
--           Smaller = faster but might miss a better candidate further back.
--           Typical value: 100
--
-- ARGV[2] = partition_key (string)
--           The JSON field name to group jobs by, e.g. "tenant_id"
--           We look for this key inside the first hash argument of the job.
--
-- ARGV[3] = key_prefix (string)
--           The prefix for Redis counter keys, e.g. "resque:fair_share:default"
--           We append ":{partition_value}:in_flight" to look up running counts.
--
-- ARGV[4] = max_in_flight (number, as string)
--           The hard cap on concurrent jobs per partition.
--           0 means no limit (every partition is always eligible).
--
-- ARGV[5] = partition_index (number, as string)
--           1-based index into the job args array for positional extraction.
--           0 means disabled (only hash-key lookup is used).
--           When set, if no hash arg contains partition_key, the script uses
--           args[partition_index] as the partition value directly.
--
-- ============================================================================
-- OUTPUT
-- ============================================================================
--
-- Returns the raw JSON string of the selected job (to be parsed by Ruby),
-- or nil if no eligible job was found.
--
-- ============================================================================

-- Parse inputs. ARGV values are always strings in Redis Lua.
local scan_size = tonumber(ARGV[1])
local partition_key = ARGV[2]
local prefix = ARGV[3]
local max_in_flight = tonumber(ARGV[4])
local partition_index = tonumber(ARGV[5])

-- ============================================================================
-- STEP 1: Read the scan window
-- ============================================================================
-- LRANGE returns elements from index 0 to scan_size-1 (inclusive on both ends).
-- If the list has fewer elements, it just returns what's available.
-- This does NOT remove anything from the list; it's a read-only peek.
local items = redis.call("LRANGE", KEYS[1], 0, scan_size - 1)

-- Nothing in the queue, nothing to do.
if #items == 0 then
    return nil
end

-- ============================================================================
-- STEP 2: Score each job and find the best candidate
-- ============================================================================
-- We scan through the items and track the "best" job seen so far.
-- "Best" = belongs to the partition with the lowest in_flight count.

local best_item = nil   -- The raw JSON string we'll return and remove
local best_score = nil  -- The in_flight count of the best partition so far

for i, item in ipairs(items) do
    -- Each `item` is a JSON string like:
    -- {"class":"ProcessRecords","args":[{"tenant_id":42,"data":"hello"}]}

    -- Decode it into a Lua table so we can inspect the args
    local payload = cjson.decode(item)

    -- Resque stores job arguments as an array under the "args" key.
    -- payload["args"] is a Lua table (1-indexed array).
    local job_args = payload["args"]

    -- Extract the partition value. First try hash-key lookup, then positional.
    local partition_value = nil
    for _, arg in ipairs(job_args) do
        if type(arg) == "table" and arg[partition_key] ~= nil then
            partition_value = arg[partition_key]
            break
        end
    end

    if partition_value == nil and partition_index > 0 then
        partition_value = job_args[partition_index]
    end

    -- If this job doesn't have a partition value, skip it.
    if partition_value ~= nil then

        -- ================================================================
        -- STEP 2a: Look up how many jobs this partition has running
        -- ================================================================
        -- Build the key: e.g. "resque:fair_share:default:42:in_flight"
        local in_flight_key = prefix .. ":" .. tostring(partition_value) .. ":in_flight"

        -- GET returns a string or nil. Convert to number, default to 0.
        -- A partition with no key means it has nothing running yet.
        local in_flight = tonumber(redis.call("GET", in_flight_key)) or 0

        -- ================================================================
        -- STEP 2b: Check if this partition is eligible
        -- ================================================================
        -- Skip partitions that have hit their max. They're "full" and
        -- should not take on more work right now.
        if max_in_flight == 0 or in_flight < max_in_flight then

            -- ============================================================
            -- STEP 2c: Is this better than our current best?
            -- ============================================================
            -- Lower in_flight = more underserved = should get priority.
            -- On equal scores, the first one we saw wins (closer to queue front).
            if best_score == nil or in_flight < best_score then
                best_score = in_flight
                best_item = item
            end

            -- Optimization: 0 in-flight is the minimum possible score.
            -- We can't find anything better, so stop scanning early.
            if best_score == 0 then
                break
            end
        end
    end
end

-- ============================================================================
-- STEP 3: Remove the winner from the queue and return it
-- ============================================================================
if best_item ~= nil then
    -- LREM removes elements from a list by value.
    -- Arguments: key, count, value
    --   count=1 means "remove the first occurrence scanning from head to tail"
    -- We use the exact JSON string from LRANGE, so it matches perfectly.
    -- This is atomic with the rest of the script; no other worker can grab it.
    redis.call("LREM", KEYS[1], 1, best_item)
    return best_item
end

-- No eligible job found. Either:
-- - Every partition in the scan window is at max_in_flight
-- - Every job in the scan window is malformed (no partition key)
-- The worker will get nil and try again on the next poll cycle.
return nil

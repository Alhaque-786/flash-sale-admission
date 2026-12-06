-- Atomically reserves exactly one unit of inventory for a request, and is
-- idempotent against SQS's at-least-once redelivery: if this requestId was
-- already resolved (RESERVED/REJECTED), it returns the prior outcome instead
-- of decrementing inventory again.
--
-- KEYS[1] inventory counter key
-- KEYS[2] state hash key for this requestId
-- KEYS[3] position zset (removed from once resolved, so live rank shrinks)
--
-- ARGV[1] requestId
-- ARGV[2] now (ms epoch, as string)
--
-- Returns: "RESERVED" | "REJECTED" | "ALREADY_RESERVED" | "ALREADY_REJECTED"

local status = redis.call("HGET", KEYS[2], "status")
if status == "RESERVED" then
  return "ALREADY_RESERVED"
elseif status == "REJECTED" then
  return "ALREADY_REJECTED"
end

local remaining = tonumber(redis.call("GET", KEYS[1]))
if remaining == nil then
  remaining = 0
end

redis.call("ZREM", KEYS[3], ARGV[1])

if remaining > 0 then
  redis.call("DECR", KEYS[1])
  redis.call("HSET", KEYS[2], "status", "RESERVED", "resolvedAt", ARGV[2])
  return "RESERVED"
else
  redis.call("HSET", KEYS[2], "status", "REJECTED", "resolvedAt", ARGV[2])
  return "REJECTED"
end

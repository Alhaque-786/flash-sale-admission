-- Atomically decides one request: reserve a ticket or reject (sold out).
-- Idempotent, so SQS at-least-once redelivery can never double-decrement.
--
-- KEYS[1] inventory counter
-- KEYS[2] state hash for this request
-- KEYS[3] position zset
-- ARGV[1] requestId
-- ARGV[2] now (ms epoch)
--
-- Returns RESERVED | REJECTED | EXPIRED | ALREADY_RESERVED | ALREADY_REJECTED

local status = redis.call("HGET", KEYS[2], "status")

-- State is gone: it outlived its TTL (user abandoned) or the admission was
-- rolled back. Either way nobody is waiting on it, so spend no inventory.
if not status then
  redis.call("ZREM", KEYS[3], ARGV[1])
  return "EXPIRED"
end

if status ~= "QUEUED" then
  return "ALREADY_" .. status
end

redis.call("ZREM", KEYS[3], ARGV[1])

local remaining = tonumber(redis.call("GET", KEYS[1]) or "0")
if remaining > 0 then
  redis.call("DECR", KEYS[1])
  redis.call("HSET", KEYS[2], "status", "RESERVED", "resolvedAt", ARGV[2])
  return "RESERVED"
end

redis.call("HSET", KEYS[2], "status", "REJECTED", "resolvedAt", ARGV[2])
return "REJECTED"

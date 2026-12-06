-- Undoes admit.lua when the follow-up SQS send fails, so the user is not left
-- QUEUED with no message behind it (and blocked from retrying by dedupe).
--
-- If the send actually reached SQS despite the client-side error (e.g. a
-- timeout after delivery) and a worker already resolved it, the request is
-- NOT rolled back: that would orphan a decremented ticket.
--
-- KEYS[1] dedupe hash
-- KEYS[2] position zset
-- KEYS[3] state hash
-- ARGV[1] userId
-- ARGV[2] requestId
--
-- Returns "ROLLED_BACK" or the request's resolved status.

local status = redis.call("HGET", KEYS[3], "status")
if status and status ~= "QUEUED" then
  return status
end

if redis.call("HGET", KEYS[1], ARGV[1]) == ARGV[2] then
  redis.call("HDEL", KEYS[1], ARGV[1])
end
redis.call("ZREM", KEYS[2], ARGV[2])
redis.call("DEL", KEYS[3])

return "ROLLED_BACK"

import { nanoid } from "nanoid";
import { redis } from "../redis";
import { keys, config } from "../config";
import { enqueueAdmission } from "../sqs";
import { AdmissionRequest, AdmissionResult, QueueState } from "../types";

/**
 * Admits a user into the flash sale queue.
 *
 * This is the only path 10M concurrent requests hit. It does exactly:
 *   1. one atomic Redis Lua call (dedupe + position + state — O(1), no DB)
 *   2. one SQS SendMessage (the actual work queue a worker will later drain)
 *
 * No inventory check, no booking logic, no Postgres — those only happen
 * once a message is dequeued by a worker, which naturally rate-limits how
 * fast the expensive path is hit regardless of admission volume.
 */
export async function admitRequest(req: AdmissionRequest): Promise<AdmissionResult> {
  const requestId = nanoid();
  const joinedAt = Date.now();

  const [finalRequestId, position, alreadyQueuedFlag] = await redis.admit(
    keys.dedupe(req.eventId),
    keys.position(req.eventId),
    keys.seq(req.eventId),
    keys.state(req.eventId, requestId),
    req.userId,
    requestId,
    String(joinedAt),
    String(config.sale.stateTtlSeconds)
  );

  const alreadyQueued = alreadyQueuedFlag === 1 || (alreadyQueuedFlag as unknown) === "1";

  // Only enqueue to SQS on a genuinely new admission — a duplicate request
  // from the same user (double-click, client retry) must not produce a
  // second message, since that message is what consumes a worker's one
  // atomic inventory decrement attempt.
  if (!alreadyQueued) {
    await enqueueAdmission({
      requestId: finalRequestId,
      userId: req.userId,
      eventId: req.eventId,
      joinedAt,
    });
  }

  return {
    requestId: finalRequestId,
    status: "QUEUED",
    position: Number(position),
    alreadyQueued,
  };
}

export async function getState(eventId: string, requestId: string): Promise<QueueState | null> {
  const raw = await redis.hgetall(keys.state(eventId, requestId));
  if (!raw || !raw.requestId) return null;

  // Live position: if still queued, re-rank against the sorted set so the
  // number the user sees keeps counting down as earlier requests resolve.
  let position = Number(raw.position);
  if (raw.status === "QUEUED") {
    const rank = await redis.zrank(keys.position(eventId), requestId);
    if (rank !== null) position = rank + 1;
  }

  return {
    requestId: raw.requestId,
    userId: raw.userId,
    status: raw.status as QueueState["status"],
    joinedAt: Number(raw.joinedAt),
    position,
  };
}

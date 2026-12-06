import { nanoid } from "nanoid";
import { redis } from "../redis";
import { keys, config } from "../config";
import { enqueueAdmission } from "../sqs";
import { logger } from "../logger";
import {
  AdmissionRequest,
  AdmissionResult,
  QueueState,
  RequestStatus,
  ServiceUnavailableError,
} from "../types";

/**
 * The only code path all 10M users hit: one Redis Lua call plus one SQS send.
 * No inventory decision and no database; workers make those later, at a rate
 * the system can sustain.
 */
export async function admitRequest({ userId, eventId }: AdmissionRequest): Promise<AdmissionResult> {
  const joinedAt = Date.now();
  const newRequestId = nanoid();

  const [requestId, position, alreadyQueued, ticketsRemaining, queueNumber] = await redis.admit(
    keys.dedupe(eventId),
    keys.position(eventId),
    keys.seq(eventId),
    keys.state(eventId, newRequestId),
    keys.inventory(eventId),
    userId,
    newRequestId,
    String(joinedAt),
    String(config.sale.stateTtlSeconds)
  );

  if (alreadyQueued === 1) {
    return rejoin(eventId, userId, requestId);
  }

  try {
    await enqueueAdmission({ requestId, userId, eventId, joinedAt });
  } catch (err) {
    logger.error({ err, requestId }, "SQS send failed; rolling back admission");
    const outcome = await redis
      .rollbackAdmission(keys.dedupe(eventId), keys.position(eventId), keys.state(eventId, requestId), userId, requestId)
      .catch((rollbackErr) => {
        // Rollback failed too: the user stays QUEUED without a message until
        // they call /join again, which resends it (see rejoin).
        logger.error({ err: rollbackErr, requestId }, "rollback failed");
        return "ROLLBACK_FAILED";
      });
    if (outcome === "ROLLED_BACK" || outcome === "ROLLBACK_FAILED") {
      throw new ServiceUnavailableError("Queue temporarily unavailable, retry shortly");
    }
    // The send reached SQS despite the error and a worker already decided it.
    return { ...(await requireState(eventId, requestId)), alreadyQueued: false };
  }

  return {
    requestId,
    status: "QUEUED",
    joinedAt,
    queueNumber,
    position,
    ticketsRemaining,
    pollAfterMs: pollAfterMs(position),
    alreadyQueued: false,
  };
}

async function rejoin(eventId: string, userId: string, requestId: string): Promise<AdmissionResult> {
  const state = await getState(eventId, requestId);
  if (!state) {
    // Dedupe entry outlived its state hash: the request expired unserved.
    const remaining = await redis.get(keys.inventory(eventId));
    return {
      requestId,
      status: "EXPIRED",
      joinedAt: 0,
      queueNumber: null,
      position: null,
      ticketsRemaining: Number(remaining ?? 0),
      pollAfterMs: null,
      alreadyQueued: true,
    };
  }

  if (state.status === "QUEUED") {
    // Self-heal a crash between admit.lua and SendMessage. Resending is safe:
    // SQS drops it inside the 5-min dedup window, and the worker's script is
    // idempotent after that. Best-effort: the user is queued either way.
    await enqueueAdmission({ requestId, userId, eventId, joinedAt: state.joinedAt }).catch((err) =>
      logger.warn({ err, requestId }, "rejoin resend failed")
    );
  }

  return { ...state, alreadyQueued: true };
}

export async function getState(eventId: string, requestId: string): Promise<QueueState | null> {
  const results = await redis
    .pipeline()
    .hgetall(keys.state(eventId, requestId))
    .zrank(keys.position(eventId), requestId)
    .get(keys.inventory(eventId))
    .exec();

  if (!results) throw new ServiceUnavailableError("Redis pipeline aborted");
  for (const [err] of results) if (err) throw err;

  const raw = results[0][1] as Record<string, string>;
  const rank = results[1][1] as number | null;
  const remaining = results[2][1] as string | null;

  if (!raw.requestId) return null;

  const status = raw.status as RequestStatus;
  const position = status === "QUEUED" && rank !== null ? rank + 1 : null;

  return {
    requestId: raw.requestId,
    status,
    joinedAt: Number(raw.joinedAt),
    queueNumber: Number(raw.seq),
    position,
    ticketsRemaining: Number(remaining ?? 0),
    pollAfterMs: pollAfterMs(position),
  };
}

async function requireState(eventId: string, requestId: string): Promise<QueueState> {
  const state = await getState(eventId, requestId);
  if (!state) throw new ServiceUnavailableError("Request state missing, retry shortly");
  return state;
}

/**
 * Status polling from millions of clients is itself a load source, so clients
 * far back in line are told to poll less often: ~position/50 ms, clamped 2s–30s.
 */
export function pollAfterMs(position: number | null): number | null {
  if (position === null) return null;
  return Math.min(30_000, Math.max(2_000, Math.round(position / 50)));
}

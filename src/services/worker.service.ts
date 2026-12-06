import { Message } from "@aws-sdk/client-sqs";
import { redis } from "../redis";
import { keys } from "../config";
import { ackMessage, pollAdmissions, AdmissionMessageBody } from "../sqs";

/**
 * One poll-process-ack cycle. Safe to run many of these concurrently (one
 * per process, or several per process) — SQS FIFO's per-MessageGroupId
 * exclusivity means two workers can never be handed the same message or
 * two messages from the same group at the same time, so no extra locking
 * is needed here on top of that.
 *
 * Processing itself is additionally idempotent (reserveInventory.lua checks
 * the request's prior resolution before touching the counter), which covers
 * the at-least-once edge case where a message's visibility timeout expires
 * mid-processing and SQS redelivers it to another worker.
 */
export async function runWorkerLoop(signal: { stopped: boolean }): Promise<void> {
  while (!signal.stopped) {
    const messages = await pollAdmissions();
    if (messages.length === 0) continue; // long-poll already waited; loop immediately

    await Promise.all(messages.map(processMessage));
  }
}

async function processMessage(message: Message): Promise<void> {
  if (!message.Body || !message.ReceiptHandle) return;

  let body: AdmissionMessageBody;
  try {
    body = JSON.parse(message.Body);
  } catch {
    // Malformed message — ack it so it doesn't block its group forever.
    await ackMessage(message.ReceiptHandle);
    return;
  }

  const now = String(Date.now());

  const outcome = await redis.reserveInventory(
    keys.inventory(body.eventId),
    keys.state(body.eventId, body.requestId),
    keys.position(body.eventId),
    body.requestId,
    now
  );

  // RESERVED / ALREADY_RESERVED / REJECTED / ALREADY_REJECTED are all
  // terminal from this worker's point of view — ack regardless, so the
  // message leaves the queue and frees its group for the next one.
  // (Starting the 10-minute payment hold on RESERVED is phase 2.)
  void outcome;

  await ackMessage(message.ReceiptHandle);
}

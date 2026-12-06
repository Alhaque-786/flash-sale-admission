import { Message } from "@aws-sdk/client-sqs";
import { setTimeout as sleep } from "timers/promises";
import { redis } from "../redis";
import { config, keys } from "../config";
import { ackMessages, pollAdmissions } from "../sqs";
import { logger } from "../logger";
import { AdmissionMessageBody } from "../types";

/**
 * Runs `concurrency` independent poll loops. SQS FIFO hands any one message
 * group to a single consumer at a time, so loops (and worker processes) never
 * see the same message or two in-flight messages from the same group.
 */
export async function runWorker(abort: AbortSignal): Promise<void> {
  await Promise.all(Array.from({ length: config.worker.concurrency }, (_, loopId) => pollLoop(loopId, abort)));
}

async function pollLoop(loopId: number, abort: AbortSignal): Promise<void> {
  while (!abort.aborted) {
    // Every receive counts toward the DLQ's maxReceiveCount, so don't pull
    // messages we can't process: a Redis outage would dead-letter the queue.
    if (redis.status !== "ready") {
      await sleep(config.worker.errorBackoffMs);
      continue;
    }
    try {
      const messages = await pollAdmissions(abort);
      if (messages.length > 0 && !(await processBatch(messages))) {
        await sleep(config.worker.errorBackoffMs);
      }
    } catch (err) {
      if (abort.aborted) break;
      logger.error({ err, loopId }, "poll loop error, backing off");
      await sleep(config.worker.errorBackoffMs);
    }
  }
}

/**
 * Messages of one group run strictly in order; different groups run in
 * parallel. A group stops at its first failure so that nothing behind it in
 * the lane is decided (or acked) before it: the failed message and the rest
 * of its group come back after the visibility timeout, still in order.
 */
async function processBatch(messages: Message[]): Promise<boolean> {
  const byGroup = new Map<string, Message[]>();
  for (const m of messages) {
    const group = m.Attributes?.MessageGroupId ?? "unknown";
    byGroup.set(group, [...(byGroup.get(group) ?? []), m]);
  }

  const done: string[] = [];
  let allSucceeded = true;
  await Promise.all(
    [...byGroup.values()].map(async (group) => {
      for (const m of group) {
        try {
          await processMessage(m);
          done.push(m.ReceiptHandle!);
        } catch (err) {
          allSucceeded = false;
          logger.error({ err, messageId: m.MessageId }, "processing failed, group halted for redelivery");
          return;
        }
      }
    })
  );

  const failedAcks = await ackMessages(done);
  if (failedAcks.length > 0) {
    // Harmless: these redeliver and reserveInventory.lua returns ALREADY_*.
    logger.warn({ count: failedAcks.length }, "some acks failed");
  }
  return allSucceeded;
}

async function processMessage(message: Message): Promise<void> {
  let body: AdmissionMessageBody;
  try {
    body = JSON.parse(message.Body ?? "");
  } catch {
    // Acked by the caller: a poison message would otherwise block its group.
    logger.warn({ messageId: message.MessageId }, "malformed message dropped");
    return;
  }

  const outcome = await redis.reserveInventory(
    keys.inventory(body.eventId),
    keys.state(body.eventId, body.requestId),
    keys.position(body.eventId),
    body.requestId,
    String(Date.now())
  );

  logger.debug({ requestId: body.requestId, outcome }, "request decided");
}

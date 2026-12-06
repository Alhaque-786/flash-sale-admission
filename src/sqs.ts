import {
  SQSClient,
  SendMessageCommand,
  ReceiveMessageCommand,
  DeleteMessageBatchCommand,
  Message,
} from "@aws-sdk/client-sqs";
import { createHash } from "crypto";
import { config } from "./config";
import { AdmissionMessageBody } from "./types";

export const sqsClient = new SQSClient({
  region: config.sqs.region,
  endpoint: config.sqs.endpoint,
});

/** Same user always maps to the same lane, so their own messages stay ordered. */
export function groupIdForUser(userId: string): string {
  const shard = createHash("sha1").update(userId).digest().readUInt32BE(0) % config.sqs.groupShardCount;
  return `shard-${shard}`;
}

export async function enqueueAdmission(body: AdmissionMessageBody): Promise<void> {
  await sqsClient.send(
    new SendMessageCommand({
      QueueUrl: config.sqs.queueUrl,
      MessageBody: JSON.stringify(body),
      MessageGroupId: groupIdForUser(body.userId),
      // SQS drops a resend with the same id inside its 5-minute dedup window.
      MessageDeduplicationId: body.requestId,
    })
  );
}

export async function pollAdmissions(abortSignal?: AbortSignal): Promise<Message[]> {
  const result = await sqsClient.send(
    new ReceiveMessageCommand({
      QueueUrl: config.sqs.queueUrl,
      MaxNumberOfMessages: config.sqs.maxMessagesPerPoll,
      WaitTimeSeconds: config.sqs.waitTimeSeconds,
      VisibilityTimeout: config.sqs.visibilityTimeoutSeconds,
      MessageSystemAttributeNames: ["MessageGroupId"],
    }),
    { abortSignal }
  );
  return result.Messages ?? [];
}

/** Deletes up to 10 messages in one call. Returns receipt handles that failed. */
export async function ackMessages(receiptHandles: string[]): Promise<string[]> {
  if (receiptHandles.length === 0) return [];
  const result = await sqsClient.send(
    new DeleteMessageBatchCommand({
      QueueUrl: config.sqs.queueUrl,
      Entries: receiptHandles.map((ReceiptHandle, i) => ({ Id: String(i), ReceiptHandle })),
    })
  );
  return (result.Failed ?? []).map((f) => receiptHandles[Number(f.Id)]);
}

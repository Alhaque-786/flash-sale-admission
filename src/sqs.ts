import {
  SQSClient,
  SendMessageCommand,
  ReceiveMessageCommand,
  DeleteMessageCommand,
  Message,
} from "@aws-sdk/client-sqs";
import { createHash } from "crypto";
import { config } from "./config";

export const sqsClient = new SQSClient({ region: config.sqs.region });

/** Deterministic shard assignment — same user always lands in the same
 * ordered lane, so a user's own retries/duplicates stay ordered relative
 * to each other even though other users fan out across other lanes. */
export function groupIdForUser(userId: string): string {
  const hash = createHash("sha1").update(userId).digest();
  const shard = hash.readUInt32BE(0) % config.sqs.groupShardCount;
  return `shard-${shard}`;
}

export interface AdmissionMessageBody {
  requestId: string;
  userId: string;
  eventId: string;
  joinedAt: number;
}

export async function enqueueAdmission(body: AdmissionMessageBody): Promise<void> {
  await sqsClient.send(
    new SendMessageCommand({
      QueueUrl: config.sqs.queueUrl,
      MessageBody: JSON.stringify(body),
      MessageGroupId: groupIdForUser(body.userId),
      // Dedup within SQS's 5-minute window: if the API retries the same
      // requestId (e.g. client timeout + retry), SQS silently drops the
      // duplicate send instead of enqueuing it twice.
      MessageDeduplicationId: body.requestId,
    })
  );
}

export async function pollAdmissions(): Promise<Message[]> {
  const result = await sqsClient.send(
    new ReceiveMessageCommand({
      QueueUrl: config.sqs.queueUrl,
      MaxNumberOfMessages: config.sqs.maxMessagesPerPoll,
      WaitTimeSeconds: config.sqs.waitTimeSeconds,
      VisibilityTimeout: config.sqs.visibilityTimeoutSeconds,
      // AttributeNames / MessageAttributeNames omitted — we don't need them,
      // keep the payload minimal for throughput.
    })
  );
  return result.Messages ?? [];
}

export async function ackMessage(receiptHandle: string): Promise<void> {
  await sqsClient.send(
    new DeleteMessageCommand({
      QueueUrl: config.sqs.queueUrl,
      ReceiptHandle: receiptHandle,
    })
  );
}

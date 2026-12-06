function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`Missing required env var ${name}`);
  return value;
}

export const config = {
  redis: {
    host: process.env.REDIS_HOST ?? "127.0.0.1",
    port: Number(process.env.REDIS_PORT ?? 6379),
    password: process.env.REDIS_PASSWORD || undefined,
  },
  sale: {
    eventId: process.env.SALE_EVENT_ID ?? "concert-2026",
    totalInventory: Number(process.env.SALE_INVENTORY ?? 50_000),
    // Must outlive the whole sale window: a request whose state expires before
    // a worker reaches it is treated as abandoned (EXPIRED) and gets no ticket.
    stateTtlSeconds: Number(process.env.STATE_TTL_SECONDS ?? 7200),
  },
  api: {
    port: Number(process.env.PORT ?? 3000),
    maxUserIdLength: 128,
  },
  sqs: {
    get queueUrl(): string {
      return required("SQS_QUEUE_URL");
    },
    region: process.env.AWS_REGION ?? "us-east-1",
    // Set to e.g. http://localhost:4566 for LocalStack; unset in AWS.
    endpoint: process.env.SQS_ENDPOINT || undefined,
    visibilityTimeoutSeconds: Number(process.env.SQS_VISIBILITY_TIMEOUT ?? 30),
    waitTimeSeconds: 20,
    maxMessagesPerPoll: 10, // SQS hard cap per ReceiveMessage
    // FIFO lets only one consumer hold a given MessageGroupId in flight. One
    // group would serialize the whole sale, so users are hashed into N lanes.
    groupShardCount: Number(process.env.SQS_GROUP_SHARDS ?? 64),
  },
  worker: {
    // Concurrent poll loops per worker process; each handles ≤10 msgs per poll.
    concurrency: Number(process.env.WORKER_CONCURRENCY ?? 4),
    errorBackoffMs: 1000,
  },
};

// The {eventId} hash tag pins every key of one sale to the same Redis Cluster
// slot, which multi-key Lua scripts require (otherwise CROSSSLOT errors).
const prefix = (eventId: string) => `sale:{${eventId}}`;

export const keys = {
  dedupe: (eventId: string) => `${prefix(eventId)}:dedupe`,
  position: (eventId: string) => `${prefix(eventId)}:position`,
  seq: (eventId: string) => `${prefix(eventId)}:seq`,
  state: (eventId: string, requestId: string) => `${prefix(eventId)}:state:${requestId}`,
  inventory: (eventId: string) => `${prefix(eventId)}:inventory`,
};

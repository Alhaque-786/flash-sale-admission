export const config = {
  redis: {
    host: process.env.REDIS_HOST ?? "127.0.0.1",
    port: Number(process.env.REDIS_PORT ?? 6379),
    password: process.env.REDIS_PASSWORD,
    // Point this at a Redis Cluster / sentinel endpoint in prod; ioredis handles both
    // via separate constructors (Redis.Cluster) — not wired here to keep this file simple.
  },
  sale: {
    eventId: process.env.SALE_EVENT_ID ?? "concert-2026",
    totalInventory: Number(process.env.SALE_INVENTORY ?? 50_000),
    holdTtlSeconds: Number(process.env.HOLD_TTL_SECONDS ?? 600), // 10 min payment window (phase 2)
    stateTtlSeconds: Number(process.env.STATE_TTL_SECONDS ?? 1800), // abandoned queue entries self-expire
  },
  sqs: {
    queueUrl: process.env.SQS_QUEUE_URL ?? "", // must end in .fifo
    region: process.env.AWS_REGION ?? "us-east-1",
    // How long a message is invisible to other consumers once received.
    // Must exceed your worst-case processing time (Lua call here is sub-ms,
    // but leave headroom for GC pauses / network blips).
    visibilityTimeoutSeconds: Number(process.env.SQS_VISIBILITY_TIMEOUT ?? 30),
    // Long polling — holds the connection open instead of hammering SQS.
    waitTimeSeconds: 20,
    maxMessagesPerPoll: 10, // SQS hard cap per ReceiveMessage call
    // FIFO guarantees only one consumer has a given MessageGroupId's messages
    // in-flight at a time. A single shared group id would serialize the whole
    // sale through one worker, so instead we hash userId into N groups —
    // N independent ordered lanes, each exclusive to one consumer, running
    // in parallel. Raise this to add worker parallelism.
    groupShardCount: Number(process.env.SQS_GROUP_SHARDS ?? 20),
  },
};

export const keys = {
  dedupe: (eventId: string) => `sale:${eventId}:dedupe`,
  stream: (eventId: string) => `sale:${eventId}:queue`,
  position: (eventId: string) => `sale:${eventId}:position`,
  seq: (eventId: string) => `sale:${eventId}:seq`,
  state: (eventId: string, requestId: string) => `sale:${eventId}:state:${requestId}`,
  inventory: (eventId: string) => `sale:${eventId}:inventory`,
  hold: (eventId: string, requestId: string) => `sale:${eventId}:hold:${requestId}`,
};

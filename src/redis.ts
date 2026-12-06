import Redis, { Result, Callback } from "ioredis";
import { readFileSync } from "fs";
import { join } from "path";
import { config } from "./config";

// Augment ioredis with the custom commands we define via defineCommand below,
// so TypeScript knows about redis.admit(...) and redis.reserveInventory(...).
declare module "ioredis" {
  interface RedisCommander<Context> {
    admit(
      dedupeKey: string,
      positionKey: string,
      seqKey: string,
      stateKey: string,
      userId: string,
      requestId: string,
      joinedAt: string,
      stateTtlSeconds: string,
      callback?: Callback<[string, string, number]>
    ): Result<[string, string, number], Context>;

    reserveInventory(
      inventoryKey: string,
      stateKey: string,
      positionKey: string,
      requestId: string,
      now: string,
      callback?: Callback<string>
    ): Result<string, Context>;
  }
}

export const redis = new Redis({
  host: config.redis.host,
  port: config.redis.port,
  password: config.redis.password,
  // Fail fast rather than queueing commands indefinitely when Redis is down —
  // under flash-sale load you want to shed, not back up.
  maxRetriesPerRequest: 2,
  enableOfflineQueue: false,
});

redis.defineCommand("admit", {
  numberOfKeys: 4,
  lua: readFileSync(join(__dirname, "lua", "admit.lua"), "utf8"),
});

redis.defineCommand("reserveInventory", {
  numberOfKeys: 3,
  lua: readFileSync(join(__dirname, "lua", "reserveInventory.lua"), "utf8"),
});

redis.on("error", (err) => {
  // eslint-disable-next-line no-console
  console.error({ err }, "redis connection error");
});

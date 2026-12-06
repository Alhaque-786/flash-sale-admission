import Redis, { Result, Callback } from "ioredis";
import { readFileSync } from "fs";
import { join } from "path";
import { config } from "./config";
import { logger } from "./logger";

declare module "ioredis" {
  interface RedisCommander<Context> {
    admit(
      dedupeKey: string,
      positionKey: string,
      seqKey: string,
      stateKey: string,
      inventoryKey: string,
      userId: string,
      requestId: string,
      joinedAt: string,
      stateTtlSeconds: string,
      callback?: Callback<[string, number, number, number, number]>
    ): Result<[string, number, number, number, number], Context>;

    rollbackAdmission(
      dedupeKey: string,
      positionKey: string,
      stateKey: string,
      userId: string,
      requestId: string,
      callback?: Callback<string>
    ): Result<string, Context>;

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
  // Under flash-sale load, fail fast and shed rather than buffer commands
  // while Redis is unreachable. Requires awaiting connectRedis() at boot.
  enableOfflineQueue: false,
  maxRetriesPerRequest: 2,
  lazyConnect: true,
});

const lua = (name: string) => readFileSync(join(__dirname, "lua", `${name}.lua`), "utf8");

redis.defineCommand("admit", { numberOfKeys: 5, lua: lua("admit") });
redis.defineCommand("rollbackAdmission", { numberOfKeys: 3, lua: lua("rollbackAdmission") });
redis.defineCommand("reserveInventory", { numberOfKeys: 3, lua: lua("reserveInventory") });

redis.on("error", (err) => logger.error({ err }, "redis error"));

export async function connectRedis(): Promise<void> {
  await redis.connect();
}

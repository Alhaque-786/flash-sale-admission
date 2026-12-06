import { redis, connectRedis } from "./redis";
import { config, keys } from "./config";
import { runWorker } from "./services/worker.service";
import { logger } from "./logger";

async function main() {
  config.sqs.queueUrl; // fail fast on missing config
  await connectRedis();

  // SETNX: only the first worker to boot seeds the sale. Restarts and extra
  // workers leave the live counter alone.
  const seeded = await redis.setnx(keys.inventory(config.sale.eventId), config.sale.totalInventory);
  if (seeded) logger.info({ inventory: config.sale.totalInventory }, "inventory seeded");

  const abort = new AbortController();
  const stop = () => {
    logger.info("stopping: in-flight batches finish, open polls are cancelled");
    abort.abort();
  };
  process.on("SIGTERM", stop);
  process.on("SIGINT", stop);

  logger.info({ concurrency: config.worker.concurrency }, "admission worker started");
  await runWorker(abort.signal);
  await redis.quit();
}

main().catch((err) => {
  logger.fatal({ err }, "worker crashed");
  process.exit(1);
});

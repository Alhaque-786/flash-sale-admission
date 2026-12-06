import { redis } from "./redis";
import { config, keys } from "./config";
import { runWorkerLoop } from "./services/worker.service";

async function bootstrap() {
  // Seed inventory once (idempotent — only sets if absent). In a real deploy
  // this is a one-time ops step run before the sale opens, not on every boot.
  await redis.setnx(keys.inventory(config.sale.eventId), config.sale.totalInventory);

  const signal = { stopped: false };
  process.on("SIGTERM", () => (signal.stopped = true));
  process.on("SIGINT", () => (signal.stopped = true));

  // eslint-disable-next-line no-console
  console.log("admission worker started");
  await runWorkerLoop(signal);
}

bootstrap().catch((err) => {
  // eslint-disable-next-line no-console
  console.error(err);
  process.exit(1);
});

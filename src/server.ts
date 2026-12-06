import express, { Request, Response, NextFunction } from "express";
import pinoHttp from "pino-http";
import { queueRouter } from "./routes/queue.routes";
import { redis, connectRedis } from "./redis";
import { config } from "./config";
import { logger } from "./logger";
import { ServiceUnavailableError } from "./types";

const app = express();
app.use(express.json({ limit: "1kb" }));
app.use(pinoHttp({ logger }));

app.use("/api/queue", queueRouter);

app.get("/healthz", (_req, res) => res.json({ ok: true }));
app.get("/readyz", async (_req, res) => {
  try {
    await redis.ping();
    res.json({ ok: true });
  } catch {
    res.status(503).json({ ok: false });
  }
});

app.use((err: Error & { status?: number }, req: Request, res: Response, _next: NextFunction) => {
  if (err.status && err.status < 500) {
    return res.status(err.status).json({ error: err.message }); // e.g. malformed JSON body
  }
  req.log.error({ err }, "request failed");
  if (err instanceof ServiceUnavailableError) {
    return res.status(503).set("Retry-After", "1").json({ error: err.message });
  }
  return res.status(500).json({ error: "Internal error" });
});

async function main() {
  config.sqs.queueUrl; // fail fast on missing config
  await connectRedis();

  const server = app.listen(config.api.port, () => logger.info({ port: config.api.port }, "admission api listening"));

  const shutdown = () => {
    logger.info("shutting down");
    server.close(() => redis.quit().finally(() => process.exit(0)));
  };
  process.on("SIGTERM", shutdown);
  process.on("SIGINT", shutdown);
}

main().catch((err) => {
  logger.fatal({ err }, "api failed to start");
  process.exit(1);
});

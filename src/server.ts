import express from "express";
import pinoHttp from "pino-http";
import { queueRouter } from "./routes/queue.routes";

const app = express();
app.use(express.json());
app.use(pinoHttp());

app.use("/api/queue", queueRouter);

app.get("/healthz", (_req, res) => res.json({ ok: true }));

const port = Number(process.env.PORT ?? 3000);
app.listen(port, () => {
  // eslint-disable-next-line no-console
  console.log(`admission api listening on :${port}`);
});

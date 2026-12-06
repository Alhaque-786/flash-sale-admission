import { Router, Request, Response } from "express";
import { admitRequest, getState } from "../services/admission.service";
import { config } from "../config";

export const queueRouter = Router();

queueRouter.post("/join", async (req: Request, res: Response) => {
  const { userId } = req.body ?? {};
  if (!userId || typeof userId !== "string") {
    return res.status(400).json({ error: "userId is required" });
  }

  const result = await admitRequest({ userId, eventId: config.sale.eventId });
  return res.status(202).json(result);
});

queueRouter.get("/status/:requestId", async (req: Request, res: Response) => {
  const state = await getState(config.sale.eventId, req.params.requestId);
  if (!state) return res.status(404).json({ error: "not found" });
  return res.json(state);
});

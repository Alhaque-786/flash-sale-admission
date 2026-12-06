import { Router, Request, Response, NextFunction } from "express";
import { admitRequest, getState } from "../services/admission.service";
import { config } from "../config";

export const queueRouter = Router();

// Express 4 does not catch rejected promises from async handlers.
const handle =
  (fn: (req: Request, res: Response) => Promise<unknown>) => (req: Request, res: Response, next: NextFunction) =>
    fn(req, res).catch(next);

queueRouter.post(
  "/join",
  handle(async (req, res) => {
    // Phase 1 trusts the body. Once auth lands, take userId from the verified
    // token instead, or anyone can queue on someone else's behalf.
    const { userId } = req.body ?? {};
    if (typeof userId !== "string" || userId.length === 0 || userId.length > config.api.maxUserIdLength) {
      return res.status(400).json({ error: `userId must be a string of 1-${config.api.maxUserIdLength} chars` });
    }

    const result = await admitRequest({ userId, eventId: config.sale.eventId });
    return res.status(result.alreadyQueued ? 200 : 202).json(result);
  })
);

queueRouter.get(
  "/status/:requestId",
  handle(async (req, res) => {
    const state = await getState(config.sale.eventId, req.params.requestId);
    if (!state) return res.status(404).json({ error: "Unknown or expired requestId" });
    return res.json(state);
  })
);

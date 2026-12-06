export type RequestStatus = "QUEUED" | "RESERVED" | "REJECTED" | "EXPIRED";

export interface AdmissionRequest {
  userId: string;
  eventId: string;
}

export interface QueueState {
  requestId: string;
  status: RequestStatus;
  joinedAt: number;
  /** Your fixed number in line at join time; kept after the request resolves. */
  queueNumber: number | null;
  /** Live 1-based place among requests still waiting; null once resolved. */
  position: number | null;
  ticketsRemaining: number;
  /** Suggested delay before the client polls /status again. */
  pollAfterMs: number | null;
}

export interface AdmissionResult extends QueueState {
  alreadyQueued: boolean;
}

export interface AdmissionMessageBody {
  requestId: string;
  userId: string;
  eventId: string;
  joinedAt: number;
}

export class ServiceUnavailableError extends Error {}

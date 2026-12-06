export type RequestStatus = "QUEUED" | "RESERVED" | "REJECTED" | "EXPIRED";

export interface AdmissionRequest {
  userId: string;
  eventId: string;
}

export interface AdmissionResult {
  requestId: string;
  status: RequestStatus;
  position: number; // 1-based; 0 once dequeued
  alreadyQueued: boolean;
}

export interface QueueState {
  requestId: string;
  userId: string;
  status: RequestStatus;
  joinedAt: number;
  position: number;
}

export interface StreamMessage {
  id: string; // stream entry id, needed for XACK
  requestId: string;
  userId: string;
  joinedAt: string;
  seq: string;
}

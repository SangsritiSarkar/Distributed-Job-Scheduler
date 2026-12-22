import { RETRY_BASE_DELAY_MS, RETRY_MAX_DELAY_MS } from "./config";
import type { Job } from "./types";
import type { Queue } from "./queue";

// ---------------------------------------------------------------------------
// Backoff math
// ---------------------------------------------------------------------------

/**
 * Calculate the delay before the next retry attempt using full-jitter
 * exponential backoff.
 *
 * Formula:
 *   cap   = min(baseMs * 2^attempt, maxMs)
 *   delay = random(0, cap)          ← "Full Jitter" (AWS blog recommendation)
 *
 * Full Jitter spreads retrying workers across a wide time window, preventing
 * the "thundering herd" problem where all workers retry a downstream service
 * at exactly the same moment.
 *
 * @param attempt  - Zero-based attempt index (0 = first failure).
 * @param baseMs   - Starting delay in milliseconds (default from .env).
 * @param maxMs    - Hard ceiling on the delay (default from .env).
 * @returns        Delay in milliseconds to wait before the next attempt.
 */
export function calcBackoff(
  attempt: number,
  baseMs: number = RETRY_BASE_DELAY_MS,
  maxMs: number = RETRY_MAX_DELAY_MS,
): number {
  const exponential = baseMs * Math.pow(2, attempt);
  const cap = Math.min(exponential, maxMs);
  // Full jitter: random value in [0, cap]
  return Math.floor(Math.random() * cap);
}

// ---------------------------------------------------------------------------
// Failure handler
// ---------------------------------------------------------------------------

/**
 * Handle a failed job execution. This function encapsulates the entire
 * retry/DLQ decision tree and is the single place where that logic lives.
 *
 * Decision:
 *  - If job.attempts < job.maxRetries  → reschedule with exponential backoff
 *  - Otherwise                         → send to Dead-Letter Queue
 *
 * The job is mutated before being rescheduled so that the updated attempt
 * count and last error are persisted in Redis.
 *
 * @param job   - The job that just failed (will be mutated).
 * @param error - The error thrown by the handler.
 * @param queue - Queue instance used to reschedule or DLQ the job.
 */
export async function handleFailure<T>(
  job: Job<T>,
  error: unknown,
  queue: Queue,
): Promise<void> {
  const errorMessage = toErrorMessage(error);

  // Increment attempt counter and record the error.
  job.attempts += 1;
  job.lastError = errorMessage;

  const attemptsLabel = `${job.attempts}/${job.maxRetries}`;

  if (job.attempts < job.maxRetries) {
    const delayMs = calcBackoff(job.attempts);
    const runAt = Date.now() + delayMs;
    job.status = "pending";
    job.scheduledAt = runAt;

    await queue.schedule(job, runAt);

    console.warn(
      `[Retry] job ${job.id} (${job.name}) failed (attempt ${attemptsLabel}). ` +
        `Retrying in ${delayMs}ms. Error: ${errorMessage}`,
    );
  } else {
    // All retries exhausted — send to DLQ.
    job.status = "dead";
    await queue.sendToDLQ(job, errorMessage);

    console.error(
      `[Retry] job ${job.id} (${job.name}) failed permanently after ` +
        `${job.attempts} attempt(s). Sent to DLQ. Error: ${errorMessage}`,
    );
  }
}

// ---------------------------------------------------------------------------
// Utility
// ---------------------------------------------------------------------------

/** Safely extract a string message from any thrown value. */
export function toErrorMessage(error: unknown): string {
  if (error instanceof Error) return error.message;
  if (typeof error === "string") return error;
  try {
    return JSON.stringify(error);
  } catch {
    return String(error);
  }
}

/**
 * Core type definitions for the distributed task scheduler.
 */

/** Possible lifecycle states of a job. */
export type JobStatus = "pending" | "processing" | "completed" | "failed" | "dead";

/**
 * A generic job envelope that wraps any user-defined payload.
 *
 * @template T - The shape of the job's data payload.
 */
export interface Job<T = unknown> {
  /** Unique identifier, generated with uuid v4 on creation. */
  id: string;

  /** Human-readable name used for logging and handler routing. */
  name: string;

  /** Arbitrary user data passed to the handler. */
  payload: T;

  /** Current lifecycle status. */
  status: JobStatus;

  /** How many times this job has been attempted so far. */
  attempts: number;

  /** Maximum number of attempts before the job is moved to the DLQ. */
  maxRetries: number;

  /** Unix timestamp (ms) when the job was first created. */
  createdAt: number;

  /**
   * Unix timestamp (ms) at which this job should run.
   * Used as the ZSET score for delayed/retry scheduling.
   */
  scheduledAt?: number;

  /** Serialised error message from the last failed attempt. */
  lastError?: string;
}

/**
 * Input accepted by Queue.enqueue(). Most fields are optional because
 * the queue itself fills in id, status, attempts, and createdAt.
 */
export interface EnqueueOptions<T = unknown> {
  name: string;
  payload: T;
  maxRetries?: number;
}

/**
 * Input accepted by Queue.schedule(). Identical to EnqueueOptions but
 * requires an explicit run-at timestamp.
 */
export interface ScheduleOptions<T = unknown> extends EnqueueOptions<T> {
  runAt: number;
}

/**
 * What gets persisted to the DLQ alongside the original job.
 */
export interface DeadLetter<T = unknown> {
  job: Job<T>;
  failedAt: number;
  finalError: string;
}

/** Handler function signature that workers invoke. */
export type JobHandler<T = unknown> = (job: Job<T>) => Promise<void>;

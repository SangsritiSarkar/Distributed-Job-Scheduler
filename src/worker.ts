import {
  QUEUE_ACTIVE,
  QUEUE_PROCESSING,
  WORKER_CONCURRENCY,
  WORKER_POLL_INTERVAL_MS,
  createRedisClient,
} from "./config";
import { Queue } from "./queue";
import { handleFailure } from "./retry";
import type { Job, JobHandler } from "./types";

// ---------------------------------------------------------------------------
// Worker options
// ---------------------------------------------------------------------------

export interface WorkerOptions<T = unknown> {
  /** Maximum number of jobs executed concurrently. Default: WORKER_CONCURRENCY env var. */
  concurrency?: number;

  /**
   * How often (ms) the poll loop checks Redis when no jobs are immediately
   * available. The blocking BLMOVE call already parks the connection for up
   * to `blockTimeoutSec` seconds, so this only fires when we're at capacity.
   * Default: WORKER_POLL_INTERVAL_MS env var.
   */
  pollIntervalMs?: number;

  /**
   * How long (seconds) the BLMOVE call blocks waiting for a job before
   * returning null. Keeping this short (1-2s) allows the shutdown signal to
   * be noticed quickly.
   */
  blockTimeoutSec?: number;

  /** Handler invoked for every job dequeued. */
  handler: JobHandler<T>;

  /**
   * Optional Queue instance to share with the caller (e.g. for the delayed
   * promoter). If omitted the worker creates its own Queue (and its own
   * Redis connection).
   */
  queue?: Queue;
}

// ---------------------------------------------------------------------------
// Worker class
// ---------------------------------------------------------------------------

/**
 * Pulls jobs from Redis and executes them with bounded concurrency.
 *
 * ## Crash safety
 * Instead of a plain LPOP, we use `BLMOVE source destination LEFT LEFT`
 * (equivalent to the older BRPOPLPUSH pattern) to atomically move a job from
 * QUEUE_ACTIVE into QUEUE_PROCESSING before we touch it.  If the process
 * crashes mid-execution the job stays in QUEUE_PROCESSING and can be rescued
 * by Queue.rescueStuckJobs() on the next startup.
 *
 * ## Concurrency
 * A simple counter (`activeCount`) acts as a semaphore.  When it reaches
 * `concurrency` the poll loop sleeps for `pollIntervalMs` before trying again.
 * This avoids spawning unbounded async tasks when jobs arrive faster than they
 * complete.
 */
export class Worker<T = unknown> {
  private readonly handler: JobHandler<T>;
  private readonly queue: Queue;
  private readonly concurrency: number;
  private readonly pollIntervalMs: number;
  private readonly blockTimeoutSec: number;

  /** Dedicated Redis connection used exclusively for the blocking pop. */
  private readonly blockingRedis = createRedisClient("worker:blocking");

  /** Number of jobs currently being executed. */
  private activeCount = 0;

  /** Set to true when a shutdown signal is received. */
  private shuttingDown = false;

  /** Resolves when all in-flight jobs have finished during shutdown. */
  private drainResolve: (() => void) | null = null;
  private readonly drainPromise: Promise<void>;

  /** Internal poll loop timer. */
  private pollTimer: NodeJS.Timeout | null = null;

  constructor(options: WorkerOptions<T>) {
    this.handler = options.handler;
    this.concurrency = options.concurrency ?? WORKER_CONCURRENCY;
    this.pollIntervalMs = options.pollIntervalMs ?? WORKER_POLL_INTERVAL_MS;
    this.blockTimeoutSec = options.blockTimeoutSec ?? 1;
    this.queue = options.queue ?? new Queue();

    // Create the drain promise once so we can await it in shutdown().
    this.drainPromise = new Promise<void>((resolve) => {
      this.drainResolve = resolve;
    });
  }

  // -------------------------------------------------------------------------
  // Lifecycle
  // -------------------------------------------------------------------------

  /**
   * Start the worker: register signal handlers and kick off the poll loop.
   */
  start(): void {
    console.log(
      `[Worker] starting — concurrency: ${this.concurrency}, ` +
        `pollInterval: ${this.pollIntervalMs}ms`,
    );

    process.on("SIGINT", () => {
      void this.shutdown("SIGINT");
    });
    process.on("SIGTERM", () => {
      void this.shutdown("SIGTERM");
    });

    // Start the delayed-job promoter on the shared queue.
    this.queue.startPromoter(this.pollIntervalMs);

    // Kick off the main poll loop immediately.
    void this.poll();
  }

  /**
   * Graceful shutdown sequence:
   * 1. Set the shuttingDown flag so the poll loop stops accepting new jobs.
   * 2. Wait for all in-flight jobs to finish (drain).
   * 3. Close Redis connections and exit.
   */
  async shutdown(signal?: string): Promise<void> {
    if (this.shuttingDown) return;
    this.shuttingDown = true;

    console.log(`\n[Worker] ${signal ?? "shutdown"} received — draining ${this.activeCount} active job(s)…`);

    this.queue.stopPromoter();

    if (this.pollTimer !== null) {
      clearTimeout(this.pollTimer);
      this.pollTimer = null;
    }

    if (this.activeCount === 0) {
      this.drainResolve?.();
    }

    await this.drainPromise;

    console.log("[Worker] all jobs drained, closing connections…");

    // Unblock the blocking Redis connection so it exits cleanly.
    await this.blockingRedis.quit().catch(() => undefined);
    await this.queue.close();

    console.log("[Worker] shutdown complete");
    process.exit(0);
  }

  // -------------------------------------------------------------------------
  // Poll loop
  // -------------------------------------------------------------------------

  /**
   * The core loop. Runs continuously until shuttingDown is true.
   *
   * Each tick:
   *  1. If at capacity, wait pollIntervalMs and try again.
   *  2. Block on Redis for up to blockTimeoutSec waiting for a job.
   *  3. If a job arrives, execute it asynchronously (fire-and-forget from
   *     the loop's perspective, but tracked via activeCount).
   */
  private async poll(): Promise<void> {
    if (this.shuttingDown) return;

    if (this.activeCount >= this.concurrency) {
      // At capacity — back off and try again after pollIntervalMs.
      this.pollTimer = setTimeout(() => void this.poll(), this.pollIntervalMs);
      return;
    }

    let rawJob: string | null = null;

    try {
      // BLMOVE atomically moves the job from QUEUE_ACTIVE to QUEUE_PROCESSING.
      // This is the Redis ≥6.2 replacement for BRPOPLPUSH.
      // Falls back gracefully: if BLMOVE is unavailable we catch and log.
      rawJob = await this.blockingRedis.blmove(
        QUEUE_ACTIVE,
        QUEUE_PROCESSING,
        "LEFT",
        "LEFT",
        this.blockTimeoutSec,
      );
    } catch (err: unknown) {
      // Connection error during shutdown is expected — bail out.
      if (this.shuttingDown) return;
      console.error("[Worker] BLMOVE error:", err);
      // Brief pause before retrying to avoid a tight error loop.
      this.pollTimer = setTimeout(() => void this.poll(), this.pollIntervalMs * 2);
      return;
    }

    if (rawJob !== null) {
      this.activeCount++;
      // Execute the job concurrently without awaiting so the loop can
      // immediately try to pick up another job.
      void this.executeJob(rawJob);
    }

    // Schedule the next poll tick immediately (the blocking call already
    // provided the "wait" when no jobs were available).
    if (!this.shuttingDown) {
      setImmediate(() => void this.poll());
    }
  }

  // -------------------------------------------------------------------------
  // Job execution
  // -------------------------------------------------------------------------

  /**
   * Parse the raw JSON string, invoke the user-provided handler, then either
   * acknowledge success or route to the retry/DLQ path.
   */
  private async executeJob(rawJob: string): Promise<void> {
    let job: Job<T>;

    try {
      job = JSON.parse(rawJob) as Job<T>;
    } catch (parseErr) {
      console.error("[Worker] failed to parse job JSON:", rawJob, parseErr);
      // Remove the unparseable entry from the processing list so it doesn't
      // block future rescues.
      await this.queue.ackProcessed(rawJob);
      this.onJobFinished();
      return;
    }

    job.status = "processing";
    console.log(`[Worker] processing job ${job.id} (${job.name}) — attempt ${job.attempts + 1}/${job.maxRetries}`);

    try {
      await this.handler(job);

      job.status = "completed";
      await this.queue.ackProcessed(rawJob);
      console.log(`[Worker] ✓ job ${job.id} (${job.name}) completed successfully`);
    } catch (err: unknown) {
      // Remove from the processing shadow list before rescheduling so the
      // job isn't both in QUEUE_PROCESSING and QUEUE_DELAYED simultaneously.
      await this.queue.ackProcessed(rawJob);
      await handleFailure(job, err, this.queue);
    } finally {
      this.onJobFinished();
    }
  }

  // -------------------------------------------------------------------------
  // Semaphore bookkeeping
  // -------------------------------------------------------------------------

  private onJobFinished(): void {
    this.activeCount--;

    if (this.shuttingDown && this.activeCount === 0) {
      this.drainResolve?.();
    }
  }

  // -------------------------------------------------------------------------
  // Diagnostics
  // -------------------------------------------------------------------------

  getActiveCount(): number {
    return this.activeCount;
  }

  isShuttingDown(): boolean {
    return this.shuttingDown;
  }
}

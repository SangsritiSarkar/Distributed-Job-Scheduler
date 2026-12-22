import { v4 as uuidv4 } from "uuid";
import type Redis from "ioredis";
import {
  QUEUE_ACTIVE,
  QUEUE_DELAYED,
  QUEUE_DLQ,
  QUEUE_PROCESSING,
  createRedisClient,
} from "./config";
import type { DeadLetter, EnqueueOptions, Job, ScheduleOptions } from "./types";

// ---------------------------------------------------------------------------
// Lua scripts — executed atomically on the Redis server so no race conditions
// can occur between the ZRANGEBYSCORE read and the subsequent ZREM + RPUSH.
// ---------------------------------------------------------------------------

/**
 * Promote all delayed jobs whose score (runAt timestamp) <= ARGV[1] from the
 * ZSET (KEYS[1]) into the active LIST (KEYS[2]).
 *
 * Returns the number of jobs promoted.
 *
 * Using a Lua script ensures that the range query and the subsequent
 * remove+push operations are atomic — two worker instances running the
 * promoter concurrently will never double-enqueue the same job.
 */
const PROMOTE_DELAYED_SCRIPT = `
local jobs = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1])
if #jobs == 0 then
  return 0
end
for _, job in ipairs(jobs) do
  redis.call('ZREM', KEYS[1], job)
  redis.call('RPUSH', KEYS[2], job)
end
return #jobs
`;

// ---------------------------------------------------------------------------
// Queue class
// ---------------------------------------------------------------------------

export class Queue {
  private readonly redis: Redis;

  /** setInterval handle for the delayed-job promoter tick. */
  private promoterTimer: NodeJS.Timeout | null = null;

  constructor(redisClient?: Redis) {
    this.redis = redisClient ?? createRedisClient("queue");
  }

  // -------------------------------------------------------------------------
  // Public API
  // -------------------------------------------------------------------------

  /**
   * Add a job to the active queue for immediate processing.
   * Jobs are appended to the right of the LIST; workers pop from the left,
   * giving strict FIFO ordering.
   */
  async enqueue<T>(options: EnqueueOptions<T>): Promise<Job<T>> {
    const job: Job<T> = {
      id: uuidv4(),
      name: options.name,
      payload: options.payload,
      status: "pending",
      attempts: 0,
      maxRetries: options.maxRetries ?? 3,
      createdAt: Date.now(),
    };

    await this.redis.rpush(QUEUE_ACTIVE, JSON.stringify(job));
    console.log(`[Queue] enqueued job ${job.id} (${job.name})`);
    return job;
  }

  /**
   * Schedule a job to run at a specific future timestamp (Unix ms).
   * The job is stored in a Redis Sorted Set with its runAt time as the score.
   * A background promoter tick moves due jobs into QUEUE_ACTIVE.
   *
   * Using a ZSET gives O(log N) inserts and O(log N + M) range queries
   * (where M is the number of due jobs), making it efficient even with
   * thousands of pending delayed jobs.
   */
  async schedule<T>(options: ScheduleOptions<T>): Promise<Job<T>>;
  async schedule<T>(job: Job<T>, runAt: number): Promise<Job<T>>;
  async schedule<T>(
    jobOrOptions: Job<T> | ScheduleOptions<T>,
    runAt?: number,
  ): Promise<Job<T>> {
    let job: Job<T>;

    if ("id" in jobOrOptions) {
      // Called with an existing Job object (e.g. from retry logic).
      job = { ...jobOrOptions, scheduledAt: runAt };
    } else {
      // Called with ScheduleOptions — create a new job envelope.
      job = {
        id: uuidv4(),
        name: jobOrOptions.name,
        payload: jobOrOptions.payload,
        status: "pending",
        attempts: 0,
        maxRetries: jobOrOptions.maxRetries ?? 3,
        createdAt: Date.now(),
        scheduledAt: jobOrOptions.runAt,
      };
      runAt = jobOrOptions.runAt;
    }

    const score = runAt ?? Date.now();
    await this.redis.zadd(QUEUE_DELAYED, score, JSON.stringify(job));
    const delayMs = score - Date.now();
    console.log(
      `[Queue] scheduled job ${job.id} (${job.name}) to run in ${Math.max(0, delayMs)}ms`,
    );
    return job;
  }

  /**
   * Move all jobs from QUEUE_DELAYED whose runAt score has been reached into
   * QUEUE_ACTIVE. Uses a Lua script to guarantee atomicity across competing
   * worker instances.
   *
   * Returns the count of promoted jobs.
   */
  async promoteDelayed(): Promise<number> {
    const now = Date.now();
    const promoted = await this.redis.eval(
      PROMOTE_DELAYED_SCRIPT,
      2,
      QUEUE_DELAYED,
      QUEUE_ACTIVE,
      now.toString(),
    ) as number;

    if (promoted > 0) {
      console.log(`[Queue] promoted ${promoted} delayed job(s) to active queue`);
    }
    return promoted;
  }

  /**
   * Start a background interval that calls promoteDelayed() every
   * `intervalMs` milliseconds. Only one promoter per Queue instance is
   * allowed; calling start() again is a no-op.
   */
  startPromoter(intervalMs = 500): void {
    if (this.promoterTimer !== null) return;
    this.promoterTimer = setInterval(() => {
      this.promoteDelayed().catch((err: unknown) => {
        console.error("[Queue] promoter error:", err);
      });
    }, intervalMs);
    // Allow the process to exit even if the timer is still running.
    this.promoterTimer.unref();
    console.log(`[Queue] delayed-job promoter started (interval: ${intervalMs}ms)`);
  }

  /** Stop the background promoter. */
  stopPromoter(): void {
    if (this.promoterTimer !== null) {
      clearInterval(this.promoterTimer);
      this.promoterTimer = null;
      console.log("[Queue] delayed-job promoter stopped");
    }
  }

  // -------------------------------------------------------------------------
  // DLQ helpers
  // -------------------------------------------------------------------------

  /**
   * Push a dead-letter record to the DLQ.
   * Called by the retry module when a job exhausts all retries.
   */
  async sendToDLQ<T>(job: Job<T>, finalError: string): Promise<void> {
    const deadLetter: DeadLetter<T> = {
      job: { ...job, status: "dead" },
      failedAt: Date.now(),
      finalError,
    };
    await this.redis.rpush(QUEUE_DLQ, JSON.stringify(deadLetter));
    console.error(
      `[Queue] job ${job.id} (${job.name}) exhausted ${job.maxRetries} retries → DLQ`,
    );
  }

  /**
   * Read up to `count` entries from the DLQ without removing them.
   * Useful for inspection / admin tooling.
   */
  async peekDLQ(count = 10): Promise<DeadLetter[]> {
    const raw = await this.redis.lrange(QUEUE_DLQ, 0, count - 1);
    return raw.map((s) => JSON.parse(s) as DeadLetter);
  }

  /** Return the number of entries currently in the DLQ. */
  async dlqLength(): Promise<number> {
    return this.redis.llen(QUEUE_DLQ);
  }

  // -------------------------------------------------------------------------
  // Processing-list helpers (used by the Worker)
  // -------------------------------------------------------------------------

  /**
   * Remove a successfully-processed job from the processing shadow list.
   * LREM removes at most one occurrence (count=1) matching the raw string.
   */
  async ackProcessed(rawJob: string): Promise<void> {
    await this.redis.lrem(QUEUE_PROCESSING, 1, rawJob);
  }

  /**
   * Rescue jobs that are stuck in the processing list (e.g. after a worker
   * crash). Moves all entries back to QUEUE_ACTIVE.
   *
   * In production you would pair this with a heartbeat/lock mechanism so
   * only orphaned jobs (older than a TTL) are rescued.
   */
  async rescueStuckJobs(): Promise<number> {
    let rescued = 0;
    // eslint-disable-next-line no-constant-condition
    while (true) {
      const raw = await this.redis.rpoplpush(QUEUE_PROCESSING, QUEUE_ACTIVE);
      if (raw === null) break;
      rescued++;
    }
    if (rescued > 0) {
      console.log(`[Queue] rescued ${rescued} stuck job(s) from processing list`);
    }
    return rescued;
  }

  // -------------------------------------------------------------------------
  // Diagnostic helpers
  // -------------------------------------------------------------------------

  async activeLength(): Promise<number> {
    return this.redis.llen(QUEUE_ACTIVE);
  }

  async processingLength(): Promise<number> {
    return this.redis.llen(QUEUE_PROCESSING);
  }

  async delayedCount(): Promise<number> {
    return this.redis.zcard(QUEUE_DELAYED);
  }

  /** Gracefully close the Redis connection owned by this Queue instance. */
  async close(): Promise<void> {
    this.stopPromoter();
    await this.redis.quit();
  }
}

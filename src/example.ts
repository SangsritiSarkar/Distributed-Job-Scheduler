/**
 * example.ts — End-to-end demonstration of the distributed task scheduler.
 *
 * What this script does:
 *  1. Creates a Queue and enqueues a mix of jobs that will succeed, fail-then-
 *     recover (retry), and fail permanently (DLQ).
 *  2. Schedules two delayed jobs that will arrive 5 seconds in the future.
 *  3. Starts a Worker with concurrency=3 to process the jobs.
 *  4. After 30 seconds, prints the DLQ contents and exits gracefully.
 *
 * Run:
 *   npm run dev
 */

import { Queue } from "./queue";
import { Worker } from "./worker";
import type { Job } from "./types";
import { createRedisClient } from "./config";

// ---------------------------------------------------------------------------
// Shared state for the demo handler
// ---------------------------------------------------------------------------

/**
 * Track how many times each job has been seen by the handler.
 * We use this to simulate transient failures: a job fails on its first
 * attempt but succeeds on subsequent attempts.
 */
const handlerSeenCounts = new Map<string, number>();

// ---------------------------------------------------------------------------
// Job handler
// ---------------------------------------------------------------------------

/**
 * The handler receives every job that the worker dequeues.
 * It simulates three scenarios:
 *
 *  - "succeed-*"          → always completes immediately.
 *  - "transient-fail-*"   → throws on the first attempt, succeeds after.
 *  - "permanent-fail-*"   → always throws, exhausts retries, ends up in DLQ.
 */
async function jobHandler(job: Job<unknown>): Promise<void> {
  // Simulate some async work (e.g. calling an external API).
  await sleep(200 + Math.random() * 300);

  if (job.name.startsWith("permanent-fail")) {
    throw new Error(`Permanent failure in job "${job.name}" — this will never succeed.`);
  }

  if (job.name.startsWith("transient-fail")) {
    const seen = (handlerSeenCounts.get(job.id) ?? 0) + 1;
    handlerSeenCounts.set(job.id, seen);

    if (seen === 1) {
      // Fail on the first attempt only.
      throw new Error(
        `Transient error on attempt ${seen} for "${job.name}" — will retry.`,
      );
    }
    // Succeeds on the second attempt.
    console.log(`  → transient job "${job.name}" recovered on attempt ${seen}`);
    return;
  }

  // Default: success.
  console.log(`  → job "${job.name}" finished (payload: ${JSON.stringify(job.payload)})`);
}

// ---------------------------------------------------------------------------
// Main demo
// ---------------------------------------------------------------------------

async function main(): Promise<void> {
  separator("Distributed Task Scheduler — Demo");

  // We use a shared Queue instance so the Worker's promoter and the demo
  // code both operate on the same Redis lists.
  const queue = new Queue(createRedisClient("demo:queue"));

  // Flush demo keys so each run starts clean (development convenience only).
  await flushDemoKeys(queue);

  // -------------------------------------------------------------------------
  // 1. Enqueue immediate jobs
  // -------------------------------------------------------------------------
  separator("Enqueueing immediate jobs");

  await queue.enqueue({ name: "succeed-alpha",   payload: { task: "compress-image", imageId: 101 } });
  await queue.enqueue({ name: "succeed-beta",    payload: { task: "send-email",     userId: 42  } });
  await queue.enqueue({ name: "succeed-gamma",   payload: { task: "generate-report", reportId: 7 } });

  // This job will fail once and then succeed on its next attempt.
  await queue.enqueue({
    name: "transient-fail-delta",
    payload: { task: "call-flaky-api", endpoint: "/v1/data" },
    maxRetries: 3,
  });

  // These jobs will fail every attempt and land in the DLQ.
  await queue.enqueue({
    name: "permanent-fail-epsilon",
    payload: { task: "broken-integration", serviceId: "payment-gateway" },
    maxRetries: 2,
  });
  await queue.enqueue({
    name: "permanent-fail-zeta",
    payload: { task: "corrupt-data-export", recordId: 999 },
    maxRetries: 2,
  });

  // -------------------------------------------------------------------------
  // 2. Schedule delayed jobs
  // -------------------------------------------------------------------------
  separator("Scheduling delayed jobs (run in 5 seconds)");

  const fiveSecondsFromNow = Date.now() + 5_000;
  await queue.schedule({
    name: "succeed-delayed-eta",
    payload: { task: "nightly-cleanup", table: "sessions" },
    runAt: fiveSecondsFromNow,
  });
  await queue.schedule({
    name: "succeed-delayed-theta",
    payload: { task: "cache-warmup", region: "us-east-1" },
    runAt: fiveSecondsFromNow,
  });

  console.log("\nQueue state after enqueueing:");
  await printQueueStats(queue);

  // -------------------------------------------------------------------------
  // 3. Start worker
  // -------------------------------------------------------------------------
  separator("Starting worker (concurrency=3, runs for 30s)");

  const worker = new Worker({
    concurrency: 3,
    pollIntervalMs: 300,
    handler: jobHandler,
    queue,
  });

  worker.start();

  // -------------------------------------------------------------------------
  // 4. Let the demo run for 30 seconds, then inspect results
  // -------------------------------------------------------------------------
  await sleep(30_000);

  separator("Demo complete — inspecting results");

  await printQueueStats(queue);
  await printDLQ(queue);

  // Trigger graceful shutdown programmatically.
  await worker.shutdown("demo-complete");
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function separator(title: string): void {
  const line = "─".repeat(60);
  console.log(`\n${line}`);
  console.log(`  ${title}`);
  console.log(line);
}

async function printQueueStats(queue: Queue): Promise<void> {
  const [active, processing, delayed, dlq] = await Promise.all([
    queue.activeLength(),
    queue.processingLength(),
    queue.delayedCount(),
    queue.dlqLength(),
  ]);
  console.log(`  Active (waiting):   ${active}`);
  console.log(`  Processing:         ${processing}`);
  console.log(`  Delayed (ZSET):     ${delayed}`);
  console.log(`  Dead-Letter Queue:  ${dlq}`);
}

async function printDLQ(queue: Queue): Promise<void> {
  const entries = await queue.peekDLQ(20);
  if (entries.length === 0) {
    console.log("\n  DLQ is empty — all jobs succeeded.");
    return;
  }

  console.log(`\n  Dead-Letter Queue (${entries.length} entr${entries.length === 1 ? "y" : "ies"}):\n`);
  for (const entry of entries) {
    console.log(`  ┌─ Job ID   : ${entry.job.id}`);
    console.log(`  │  Name     : ${entry.job.name}`);
    console.log(`  │  Attempts : ${entry.job.attempts}/${entry.job.maxRetries}`);
    console.log(`  │  Failed at: ${new Date(entry.failedAt).toISOString()}`);
    console.log(`  │  Error    : ${entry.finalError}`);
    console.log(`  │  Payload  : ${JSON.stringify(entry.job.payload)}`);
    console.log(`  └${"─".repeat(50)}`);
  }
}

/**
 * Clear all scheduler keys before each demo run so output is deterministic.
 * In production you would never do this.
 */
async function flushDemoKeys(_queue: Queue): Promise<void> {
  const tempClient = createRedisClient("demo:flush");
  const keys = await tempClient.keys("scheduler:*");
  if (keys.length > 0) {
    await tempClient.del(...keys);
    console.log(`[Demo] flushed ${keys.length} existing scheduler key(s) for a clean run`);
  }
  await tempClient.quit();
}

// ---------------------------------------------------------------------------
// Entrypoint
// ---------------------------------------------------------------------------

main().catch((err: unknown) => {
  console.error("[Demo] fatal error:", err);
  process.exit(1);
});

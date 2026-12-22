import express from "express";
import path from "path";
import { Queue } from "./queue";
import { Worker } from "./worker";
import { createRedisClient } from "./config";
import type { Job } from "./types";

const app = express();
app.use(express.json());
app.use(express.static(path.join(__dirname, "../public")));

// Initialize Queue
const queue = new Queue(createRedisClient("web:queue"));

// ---------------------------------------------------------------------------
// Worker Handler (Same logic as example.ts)
// ---------------------------------------------------------------------------
const handlerSeenCounts = new Map<string, number>();

async function jobHandler(job: Job<unknown>): Promise<void> {
  // Simulate some async work
  await new Promise((res) => setTimeout(res, 200 + Math.random() * 300));

  if (job.name.startsWith("permanent-fail")) {
    throw new Error(`Permanent failure in job "${job.name}".`);
  }

  if (job.name.startsWith("transient-fail")) {
    const seen = (handlerSeenCounts.get(job.id) ?? 0) + 1;
    handlerSeenCounts.set(job.id, seen);

    if (seen === 1) {
      throw new Error(`Transient error on attempt ${seen} for "${job.name}"`);
    }
    console.log(`  → transient job "${job.name}" recovered on attempt ${seen}`);
    return;
  }

  console.log(`  → job "${job.name}" finished (payload: ${JSON.stringify(job.payload)})`);
}

// Start worker in the background
const worker = new Worker({
  concurrency: 3,
  pollIntervalMs: 300,
  handler: jobHandler,
  queue,
});
worker.start();

// ---------------------------------------------------------------------------
// API Endpoints
// ---------------------------------------------------------------------------

// 1. Get queue statistics
app.get("/api/stats", async (_req, res) => {
  try {
    const [active, processing, delayed, dlqLength] = await Promise.all([
      queue.activeLength(),
      queue.processingLength(),
      queue.delayedCount(),
      queue.dlqLength(),
    ]);
    return res.json({ active, processing, delayed, dlq: dlqLength });
  } catch (error) {
    return res.status(500).json({ error: String(error) });
  }
});

// 2. Get DLQ items
app.get("/api/dlq", async (_req, res) => {
  try {
    const entries = await queue.peekDLQ(50);
    return res.json(entries);
  } catch (error) {
    return res.status(500).json({ error: String(error) });
  }
});

// 3. Enqueue a job
app.post("/api/enqueue", async (req, res) => {
  const { type } = req.body;
  
  try {
    let job;
    if (type === "success") {
      job = await queue.enqueue({
        name: `succeed-${Math.floor(Math.random() * 1000)}`,
        payload: { task: "quick-task", time: Date.now() },
      });
    } else if (type === "transient") {
      job = await queue.enqueue({
        name: `transient-fail-${Math.floor(Math.random() * 1000)}`,
        payload: { task: "flaky-api" },
        maxRetries: 3,
      });
    } else if (type === "permanent") {
      job = await queue.enqueue({
        name: `permanent-fail-${Math.floor(Math.random() * 1000)}`,
        payload: { task: "broken-data" },
        maxRetries: 2,
      });
    } else if (type === "delayed") {
      job = await queue.schedule({
        name: `delayed-task-${Math.floor(Math.random() * 1000)}`,
        payload: { task: "future-work" },
        runAt: Date.now() + 5000, // 5 seconds in the future
      });
    } else {
      return res.status(400).json({ error: "Invalid job type" });
    }
    return res.json({ success: true, job });
  } catch (error) {
    return res.status(500).json({ error: String(error) });
  }
});

// 4. Clear/Flush Redis DB (for demo purposes)
app.post("/api/flush", async (_req, res) => {
  try {
    const tempClient = createRedisClient("web:flush");
    const keys = await tempClient.keys("scheduler:*");
    if (keys.length > 0) {
      await tempClient.del(...keys);
    }
    await tempClient.quit();
    handlerSeenCounts.clear(); // reset local state
    return res.json({ success: true });
  } catch (error) {
    return res.status(500).json({ error: String(error) });
  }
});

// Start Server
const PORT = process.env.PORT || 3000;
app.listen(PORT, () => {
  console.log(`\n🚀 Web Dashboard running at: http://localhost:${PORT}\n`);
});

// Handle graceful shutdown
process.on("SIGINT", async () => {
  await worker.shutdown("SIGINT");
  process.exit(0);
});
process.on("SIGTERM", async () => {
  await worker.shutdown("SIGTERM");
  process.exit(0);
});

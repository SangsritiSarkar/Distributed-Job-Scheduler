import path from "path";
import dotenv from "dotenv";
import Redis from "ioredis";

// Load .env from the project root, silently skip if it doesn't exist.
dotenv.config({ path: path.resolve(process.cwd(), ".env") });

// ---------------------------------------------------------------------------
// Redis connection
// ---------------------------------------------------------------------------

function getEnv(key: string, fallback: string): string {
  return process.env[key] ?? fallback;
}

export const REDIS_HOST = getEnv("REDIS_HOST", "127.0.0.1");
export const REDIS_PORT = parseInt(getEnv("REDIS_PORT", "6379"), 10);
export const REDIS_PASSWORD = getEnv("REDIS_PASSWORD", "") || undefined;

/**
 * Create a fresh ioredis client.
 * Callers may create multiple clients (worker + queue each need their own
 * because BRPOPLPUSH blocks the connection).
 */
export function createRedisClient(name?: string): Redis {
  const client = new Redis({
    host: REDIS_HOST,
    port: REDIS_PORT,
    password: REDIS_PASSWORD,
    // Reconnect with capped exponential backoff.
    retryStrategy: (times) => Math.min(times * 100, 3000),
    // Surface connection errors to the caller instead of crashing silently.
    enableOfflineQueue: true,
    lazyConnect: false,
    connectionName: name ?? "task-scheduler",
  });

  client.on("error", (err: Error) => {
    console.error(`[Redis${name ? `:${name}` : ""}] connection error:`, err.message);
  });

  client.on("connect", () => {
    console.log(`[Redis${name ? `:${name}` : ""}] connected to ${REDIS_HOST}:${REDIS_PORT}`);
  });

  return client;
}

// ---------------------------------------------------------------------------
// Queue key constants
// ---------------------------------------------------------------------------

const NAMESPACE = getEnv("QUEUE_NAMESPACE", "scheduler");

/**
 * Redis LIST — jobs waiting to be picked up by a worker (FIFO via RPUSH/BLPOP).
 */
export const QUEUE_ACTIVE = `${NAMESPACE}:active`;

/**
 * Redis LIST — jobs currently being executed, held here atomically so a
 * crashed worker can be detected and re-queued (the "processing" shadow list).
 */
export const QUEUE_PROCESSING = `${NAMESPACE}:processing`;

/**
 * Redis ZSET — delayed and retry jobs, sorted by the Unix-ms timestamp at
 * which they should next run. A background ticker promotes due jobs to
 * QUEUE_ACTIVE.
 */
export const QUEUE_DELAYED = `${NAMESPACE}:delayed`;

/**
 * Redis LIST — jobs that have exhausted all retries, stored as JSON for
 * manual inspection.
 */
export const QUEUE_DLQ = `${NAMESPACE}:dlq`;

// ---------------------------------------------------------------------------
// Worker / retry tuning
// ---------------------------------------------------------------------------

export const WORKER_CONCURRENCY = parseInt(getEnv("WORKER_CONCURRENCY", "5"), 10);
export const WORKER_POLL_INTERVAL_MS = parseInt(getEnv("WORKER_POLL_INTERVAL_MS", "500"), 10);
export const RETRY_BASE_DELAY_MS = parseInt(getEnv("RETRY_BASE_DELAY_MS", "1000"), 10);
export const RETRY_MAX_DELAY_MS = parseInt(getEnv("RETRY_MAX_DELAY_MS", "30000"), 10);

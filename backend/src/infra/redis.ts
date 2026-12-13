import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import crypto from 'node:crypto';
import { Redis } from 'ioredis';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

export const REDIS_HOST = process.env.REDIS_HOST || '127.0.0.1';
export const REDIS_PORT = Number(process.env.REDIS_PORT || 6379);

export const STOCK_KEY = 'stock:item_1';
export const LOCK_KEY = 'lock:item_1';
export const TELEMETRY_CHANNEL = 'pulsestream:events';
export const INITIAL_STOCK = 100;

export const redisConnectionOptions = {
  host: REDIS_HOST,
  port: REDIS_PORT,
  maxRetriesPerRequest: null as null,
  enableReadyCheck: true,
  retryStrategy(times: number) {
    return Math.min(times * 200, 3000);
  },
};

export const redis = new Redis(redisConnectionOptions);
export const redisSub = new Redis(redisConnectionOptions);

let reserveStockSha: string | null = null;
const reserveStockLuaPath = path.resolve(__dirname, '../lua/reserveStock.lua');
const reserveStockLuaSource = fs.readFileSync(reserveStockLuaPath, 'utf8');

const releaseLockLua = `
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
`;

export interface TelemetryEvent {
  type:
    | 'lock_acquired'
    | 'stock_reserved'
    | 'stock_rejected'
    | 'bullmq_delayed'
    | 'bullmq_active'
    | 'bullmq_completed'
    | 'bullmq_failed'
    | 'kafka_produced'
    | 'kafka_consumed'
    | 'system';
  timestamp: number;
  message: string;
  meta?: Record<string, unknown>;
}

export async function publishTelemetryEvent(event: TelemetryEvent): Promise<void> {
  try {
    await redis.publish(TELEMETRY_CHANNEL, JSON.stringify(event));
  } catch {
    // Non-fatal if Redis is reconnecting
  }
}

export async function initRedisState(): Promise<void> {
  reserveStockSha = (await redis.script('LOAD', reserveStockLuaSource)) as string;
  const existing = await redis.get(STOCK_KEY);
  if (existing === null) {
    await redis.set(STOCK_KEY, String(INITIAL_STOCK));
  }
}

export interface LockHandle {
  token: string;
  attempts: number;
}

/**
 * Acquires distributed lock `lock:item_1` via `SET NX EX 5`.
 * Spins briefly under flash-sale burst contention so concurrent buyers serialize cleanly.
 */
export async function acquireItemLock(
  maxWaitMs = 2500
): Promise<LockHandle | null> {
  const token = crypto.randomUUID();
  const startedAt = Date.now();
  let attempts = 0;

  while (Date.now() - startedAt < maxWaitMs) {
    attempts += 1;
    const result = await redis.set(LOCK_KEY, token, 'EX', 5, 'NX');
    if (result === 'OK') {
      void publishTelemetryEvent({
        type: 'lock_acquired',
        timestamp: Date.now(),
        message: `LOCK ${LOCK_KEY} ACQUIRED (TRY #${attempts})`,
        meta: { lockKey: LOCK_KEY, attempts },
      });
      return { token, attempts };
    }
    const jitterMs = 8 + Math.floor(Math.random() * 18);
    await new Promise((resolve) => setTimeout(resolve, jitterMs));
  }

  return null;
}

export async function releaseItemLock(token: string): Promise<void> {
  try {
    await redis.eval(releaseLockLua, 1, LOCK_KEY, token);
  } catch {
    // Lock may have expired naturally
  }
}

export interface ReserveResult {
  status: 'OK' | 'RATE_LIMITED' | 'OUT_OF_STOCK';
  remainingStock: number;
  rateCount: number;
}

export async function runReserveStockLua(
  userId: string,
  qty: number,
  maxReq = 12,
  windowSec = 10
): Promise<ReserveResult> {
  const rateKey = `rate:user:${userId}`;
  let raw: [string, number, number];

  try {
    if (!reserveStockSha) {
      reserveStockSha = (await redis.script('LOAD', reserveStockLuaSource)) as string;
    }
    raw = (await redis.evalsha(
      reserveStockSha,
      2,
      STOCK_KEY,
      rateKey,
      String(qty),
      String(maxReq),
      String(windowSec)
    )) as [string, number, number];
  } catch {
    // Fallback if script cache was flushed
    reserveStockSha = (await redis.script('LOAD', reserveStockLuaSource)) as string;
    raw = (await redis.evalsha(
      reserveStockSha,
      2,
      STOCK_KEY,
      rateKey,
      String(qty),
      String(maxReq),
      String(windowSec)
    )) as [string, number, number];
  }

  return {
    status: raw[0] as ReserveResult['status'],
    remainingStock: Number(raw[1]),
    rateCount: Number(raw[2]),
  };
}

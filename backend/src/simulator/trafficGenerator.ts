import crypto from 'node:crypto';
import {
  INITIAL_STOCK,
  STOCK_KEY,
  acquireItemLock,
  publishTelemetryEvent,
  redis,
  releaseItemLock,
  runReserveStockLua,
} from '../infra/redis.js';
import {
  enqueuePaymentTimeout,
  enqueueReceiptJob,
  orderTasksQueue,
} from '../infra/bullmq.js';
import { isKafkaReady, produceOrderConfirmed } from '../infra/kafka.js';
import {
  resetKafkaWorkerCounters,
  toggleNotificationConsumer,
} from '../workers/kafkaWorkers.js';

export interface SimulatorStats {
  totalRequests: number;
  reserved: number;
  confirmed: number;
  abandoned: number;
  outOfStock: number;
  rateLimited: number;
  lockTimeouts: number;
}

const DEMO_USERS = [
  'usr_alpha',
  'usr_bravo',
  'usr_charlie',
  'usr_delta',
  'usr_echo',
  'usr_foxtrot',
  'usr_golf',
  'usr_hotel',
  'usr_india',
  'usr_juliet',
  'usr_kilo',
  'usr_lima',
];

let trafficRunning = false;
let trafficTimeout: NodeJS.Timeout | null = null;
let burstActive = false;

const stats: SimulatorStats = {
  totalRequests: 0,
  reserved: 0,
  confirmed: 0,
  abandoned: 0,
  outOfStock: 0,
  rateLimited: 0,
  lockTimeouts: 0,
};

export function getSimulatorState() {
  return {
    trafficRunning,
    burstActive,
    stats: { ...stats },
  };
}

export interface CheckoutOptions {
  userId: string;
  qty: number;
  abandoned?: boolean;
  simulateReceiptFailure?: 'none' | 'transient' | 'deadletter';
  holdLockMs?: number;
  maxRatePerWindow?: number;
}

export interface CheckoutOutcome {
  orderId: string;
  userId: string;
  status: 'CONFIRMED' | 'ABANDONED_PENDING' | 'OUT_OF_STOCK' | 'RATE_LIMITED' | 'LOCK_TIMEOUT';
  remainingStock: number;
  partition?: number;
}

export async function processCheckout(opts: CheckoutOptions): Promise<CheckoutOutcome> {
  stats.totalRequests += 1;
  const orderId = `ord_${crypto.randomBytes(3).toString('hex')}`;

  // Step 1: Distributed Lock (Redis SET NX EX 5)
  const lock = await acquireItemLock(3000);
  if (!lock) {
    stats.lockTimeouts += 1;
    await publishTelemetryEvent({
      type: 'stock_rejected',
      timestamp: Date.now(),
      message: `LOCK CONTENTION TIMEOUT [${opts.userId}]`,
      meta: { userId: opts.userId, orderId },
    });
    return {
      orderId,
      userId: opts.userId,
      status: 'LOCK_TIMEOUT',
      remainingStock: Number((await redis.get(STOCK_KEY)) ?? 0),
    };
  }

  let reserveResult: Awaited<ReturnType<typeof runReserveStockLua>>;
  try {
    // Optional brief hold so lock:item_1 is visible in SCAN + TTL during normal traffic
    if (opts.holdLockMs && opts.holdLockMs > 0) {
      await new Promise((resolve) => setTimeout(resolve, opts.holdLockMs));
    }

    // Step 2: Atomic Lua rate-limit + stock check & decrement
    reserveResult = await runReserveStockLua(
      opts.userId,
      opts.qty,
      opts.maxRatePerWindow ?? 10,
      10
    );
  } finally {
    await releaseItemLock(lock.token);
  }

  if (reserveResult.status === 'RATE_LIMITED') {
    stats.rateLimited += 1;
    await publishTelemetryEvent({
      type: 'stock_rejected',
      timestamp: Date.now(),
      message: `RATE LIMIT HIT: ${opts.userId} (${reserveResult.rateCount}/10s)`,
      meta: { userId: opts.userId, orderId, rateCount: reserveResult.rateCount },
    });
    return {
      orderId,
      userId: opts.userId,
      status: 'RATE_LIMITED',
      remainingStock: reserveResult.remainingStock,
    };
  }

  if (reserveResult.status === 'OUT_OF_STOCK') {
    stats.outOfStock += 1;
    await publishTelemetryEvent({
      type: 'stock_rejected',
      timestamp: Date.now(),
      message: `SOLD OUT: ${opts.userId} REJECTED (STOCK=0000)`,
      meta: { userId: opts.userId, orderId, remainingStock: 0 },
    });
    return {
      orderId,
      userId: opts.userId,
      status: 'OUT_OF_STOCK',
      remainingStock: reserveResult.remainingStock,
    };
  }

  stats.reserved += 1;
  const orderKey = `order:${orderId}`;
  const isAbandoned = Boolean(opts.abandoned);

  // Store short-TTL order Hash in Redis so keyspace table displays HASH entries
  await redis.hset(orderKey, {
    userId: opts.userId,
    qty: String(opts.qty),
    status: isAbandoned ? 'PENDING_PAYMENT' : 'CONFIRMED',
    createdAt: String(Date.now()),
  });
  await redis.expire(orderKey, 120);

  await publishTelemetryEvent({
    type: 'stock_reserved',
    timestamp: Date.now(),
    message: `RESERVED ${opts.qty}x FOR ${opts.userId} -> STOCK=${String(reserveResult.remainingStock).padStart(4, '0')}`,
    meta: {
      orderId,
      userId: opts.userId,
      qty: opts.qty,
      remainingStock: reserveResult.remainingStock,
    },
  });

  // Step 3: BullMQ Delayed Payment Timeout Job (ZSET bull:order-tasks:delayed)
  await enqueuePaymentTimeout(
    {
      orderId,
      userId: opts.userId,
      qty: opts.qty,
      abandoned: isAbandoned,
    },
    15000
  );

  if (isAbandoned) {
    stats.abandoned += 1;
    await publishTelemetryEvent({
      type: 'bullmq_delayed',
      timestamp: Date.now(),
      message: `CART ABANDONED [${orderId}] -> 15s ZSET TIMEOUT ARMED`,
      meta: { orderId, userId: opts.userId, delayMs: 15000 },
    });
    return {
      orderId,
      userId: opts.userId,
      status: 'ABANDONED_PENDING',
      remainingStock: reserveResult.remainingStock,
    };
  }

  // Step 4: Produce Order Confirmed to Apache Kafka (deterministic userId partition hash)
  stats.confirmed += 1;
  let partition: number | undefined;
  if (isKafkaReady()) {
    const produced = await produceOrderConfirmed({
      orderId,
      userId: opts.userId,
      qty: opts.qty,
      remainingStock: reserveResult.remainingStock,
      timestamp: Date.now(),
    });
    partition = produced.partition;
    await publishTelemetryEvent({
      type: 'kafka_produced',
      timestamp: Date.now(),
      message: `KAFKA P${produced.partition} <- ${opts.userId} (${orderId})`,
      meta: { orderId, userId: opts.userId, partition: produced.partition },
    });
  }

  // Step 6: Enqueue BullMQ Receipt Worker Job (exponential backoff on simulated failure)
  await enqueueReceiptJob({
    orderId,
    userId: opts.userId,
    qty: opts.qty,
    shouldFailOnce: opts.simulateReceiptFailure === 'transient',
    shouldDeadLetter: opts.simulateReceiptFailure === 'deadletter',
  });

  return {
    orderId,
    userId: opts.userId,
    status: 'CONFIRMED',
    remainingStock: reserveResult.remainingStock,
    partition,
  };
}

function scheduleNextTrafficTick(): void {
  if (!trafficRunning) return;
  const delayMs = 300 + Math.floor(Math.random() * 900); // 300ms - 1200ms
  trafficTimeout = setTimeout(async () => {
    if (!trafficRunning) return;
    try {
      const userId = DEMO_USERS[Math.floor(Math.random() * DEMO_USERS.length)];
      const qty = Math.random() < 0.8 ? 1 : 2;
      const chaosRoll = Math.random();

      // 20% chaos: 10% abandoned cart (ZSET timeout), 6% transient retry, 4% DLQ fail
      const abandoned = chaosRoll < 0.10;
      let simulateReceiptFailure: CheckoutOptions['simulateReceiptFailure'] = 'none';
      if (!abandoned) {
        if (chaosRoll < 0.16) {
          simulateReceiptFailure = 'transient';
        } else if (chaosRoll < 0.20) {
          simulateReceiptFailure = 'deadletter';
        }
      }

      await processCheckout({
        userId,
        qty,
        abandoned,
        simulateReceiptFailure,
        holdLockMs: 25,
      });
    } catch {
      // Keep simulator resilient
    } finally {
      scheduleNextTrafficTick();
    }
  }, delayMs);
}

export function startTrafficSimulator(): boolean {
  if (trafficRunning) return true;
  trafficRunning = true;
  void publishTelemetryEvent({
    type: 'system',
    timestamp: Date.now(),
    message: 'SIMULATOR STARTED (300ms-1200ms RANDOM TRAFFIC)',
  });
  scheduleNextTrafficTick();
  return true;
}

export function stopTrafficSimulator(): boolean {
  trafficRunning = false;
  if (trafficTimeout) {
    clearTimeout(trafficTimeout);
    trafficTimeout = null;
  }
  void publishTelemetryEvent({
    type: 'system',
    timestamp: Date.now(),
    message: 'SIMULATOR STOPPED',
  });
  return false;
}

export async function runFlashBurst(count = 100) {
  if (burstActive) {
    return { alreadyRunning: true, count: 0 };
  }
  burstActive = true;
  const startedAt = Date.now();

  await publishTelemetryEvent({
    type: 'system',
    timestamp: startedAt,
    message: `FLASH BURST LAUNCHED: ${count} CONCURRENT REQUESTS`,
    meta: { count },
  });

  try {
    const requests = Array.from({ length: count }, (_, idx) => {
      // Distinct burst users so lock + atomic Lua stock decrement are stress-tested cleanly
      const userId = `burst_${String(idx + 1).padStart(3, '0')}`;
      const chaosRoll = Math.random();
      const abandoned = chaosRoll < 0.08;
      const simulateReceiptFailure: CheckoutOptions['simulateReceiptFailure'] =
        !abandoned && chaosRoll < 0.16
          ? 'transient'
          : !abandoned && chaosRoll < 0.2
            ? 'deadletter'
            : 'none';

      return processCheckout({
        userId,
        qty: 1,
        abandoned,
        simulateReceiptFailure,
        holdLockMs: 4,
        maxRatePerWindow: 20,
      });
    });

    const outcomes = await Promise.all(requests);
    const summary = {
      count,
      durationMs: Date.now() - startedAt,
      confirmed: outcomes.filter((o) => o.status === 'CONFIRMED').length,
      abandoned: outcomes.filter((o) => o.status === 'ABANDONED_PENDING').length,
      outOfStock: outcomes.filter((o) => o.status === 'OUT_OF_STOCK').length,
      rateLimited: outcomes.filter((o) => o.status === 'RATE_LIMITED').length,
      lockTimeouts: outcomes.filter((o) => o.status === 'LOCK_TIMEOUT').length,
      finalStock: Number((await redis.get(STOCK_KEY)) ?? 0),
    };

    await publishTelemetryEvent({
      type: 'system',
      timestamp: Date.now(),
      message: `BURST DONE (${summary.durationMs}ms): OK=${summary.confirmed + summary.abandoned} SOLD_OUT=${summary.outOfStock} STOCK=${summary.finalStock}`,
      meta: summary,
    });

    return summary;
  } finally {
    burstActive = false;
  }
}

export async function toggleConsumerGroup() {
  const paused = await toggleNotificationConsumer();
  return { notificationPaused: paused };
}

export async function resetSimulationStock(stockAmount = INITIAL_STOCK) {
  await redis.set(STOCK_KEY, String(stockAmount));

  // Clear transient rate-limit and order keys cleanly
  const deleteByPrefix = async (pattern: string) => {
    let cursor = '0';
    do {
      const [next, keys] = await redis.scan(cursor, 'MATCH', pattern, 'COUNT', 100);
      cursor = next;
      if (keys.length > 0) {
        await redis.del(...keys);
      }
    } while (cursor !== '0');
  };

  await Promise.all([
    deleteByPrefix('rate:user:*'),
    deleteByPrefix('order:*'),
    orderTasksQueue.clean(0, 1000, 'completed').catch(() => []),
    orderTasksQueue.clean(0, 1000, 'failed').catch(() => []),
  ]);

  stats.totalRequests = 0;
  stats.reserved = 0;
  stats.confirmed = 0;
  stats.abandoned = 0;
  stats.outOfStock = 0;
  stats.rateLimited = 0;
  stats.lockTimeouts = 0;
  resetKafkaWorkerCounters();

  await publishTelemetryEvent({
    type: 'system',
    timestamp: Date.now(),
    message: `STOCK RESET TO ${String(stockAmount).padStart(4, '0')} & RATE KEYS CLEARED`,
    meta: { stock: stockAmount },
  });

  return { stock: stockAmount };
}

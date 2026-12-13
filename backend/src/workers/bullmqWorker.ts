import { Worker, type Job } from 'bullmq';
import {
  ORDER_TASKS_QUEUE,
  type OrderTaskJobData,
  type PaymentTimeoutJobData,
  type ReceiptJobData,
} from '../infra/bullmq.js';
import {
  publishTelemetryEvent,
  redis,
  redisConnectionOptions,
  STOCK_KEY,
} from '../infra/redis.js';

let orderWorker: Worker<OrderTaskJobData> | null = null;

export function startBullMQWorker(): Worker<OrderTaskJobData> {
  if (orderWorker) return orderWorker;

  orderWorker = new Worker<OrderTaskJobData>(
    ORDER_TASKS_QUEUE,
    async (job: Job<OrderTaskJobData>) => {
      const attempt = job.attemptsMade + 1;
      const maxAttempts = job.opts.attempts ?? 3;

      await publishTelemetryEvent({
        type: 'bullmq_active',
        timestamp: Date.now(),
        message: `JOB ${job.name.toUpperCase()} [${job.data.orderId}] ATTEMPT ${attempt}/${maxAttempts}`,
        meta: {
          jobId: job.id,
          name: job.name,
          orderId: job.data.orderId,
          attempt,
          maxAttempts,
        },
      });

      if (job.name === 'payment-timeout') {
        const data = job.data as PaymentTimeoutJobData;
        const orderKey = `order:${data.orderId}`;
        const status = await redis.hget(orderKey, 'status');

        if (status === 'PENDING_PAYMENT') {
          await redis.hset(orderKey, 'status', 'EXPIRED');
          await redis.incrby(STOCK_KEY, data.qty);
          await publishTelemetryEvent({
            type: 'bullmq_completed',
            timestamp: Date.now(),
            message: `TIMEOUT ${data.orderId}: ABANDONED CART -> RESTORED +${data.qty} STOCK`,
            meta: { orderId: data.orderId, restoredQty: data.qty },
          });
          return { outcome: 'EXPIRED_STOCK_RESTORED', restoredQty: data.qty };
        }

        return { outcome: 'ALREADY_CONFIRMED' };
      }

      if (job.name === 'send-receipt') {
        const data = job.data as ReceiptJobData;
        // Brief simulated receipt generation latency so ACTIVE state is observable
        await new Promise((resolve) => setTimeout(resolve, 140));

        if (data.shouldDeadLetter) {
          throw new Error(`SMTP_GATEWAY_503 (${attempt}/${maxAttempts})`);
        }

        if (data.shouldFailOnce && attempt < 2) {
          throw new Error(`TRANSIENT_TIMEOUT_RETRY (${attempt}/${maxAttempts})`);
        }

        const orderKey = `order:${data.orderId}`;
        const exists = await redis.exists(orderKey);
        if (exists) {
          await redis.hset(orderKey, 'receipt', 'SENT');
        }

        return { outcome: 'RECEIPT_DISPATCHED', orderId: data.orderId };
      }

      return { outcome: 'UNKNOWN_JOB' };
    },
    {
      connection: redisConnectionOptions,
      concurrency: 4,
    }
  );

  orderWorker.on('completed', (job) => {
    void publishTelemetryEvent({
      type: 'bullmq_completed',
      timestamp: Date.now(),
      message: `BULLMQ DONE: ${job.name} (${job.data.orderId})`,
      meta: { jobId: job.id, name: job.name, orderId: job.data.orderId },
    });
  });

  orderWorker.on('failed', (job, err) => {
    if (!job) return;
    const maxAttempts = job.opts.attempts ?? 3;
    const willRetry = job.attemptsMade < maxAttempts;
    void publishTelemetryEvent({
      type: willRetry ? 'bullmq_delayed' : 'bullmq_failed',
      timestamp: Date.now(),
      message: willRetry
        ? `BULLMQ RETRY ${job.attemptsMade}/${maxAttempts} (${job.data.orderId}): ${err.message}`
        : `BULLMQ DLQ FAILED (${job.data.orderId}): ${err.message}`,
      meta: {
        jobId: job.id,
        name: job.name,
        orderId: job.data.orderId,
        attemptsMade: job.attemptsMade,
        maxAttempts,
        error: err.message,
      },
    });
  });

  return orderWorker;
}

export async function stopBullMQWorker(): Promise<void> {
  if (orderWorker) {
    await orderWorker.close();
    orderWorker = null;
  }
}

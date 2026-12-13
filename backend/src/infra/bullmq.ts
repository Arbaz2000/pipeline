import { Queue } from 'bullmq';
import { redisConnectionOptions } from './redis.js';

export const ORDER_TASKS_QUEUE = 'order-tasks';

export interface PaymentTimeoutJobData {
  orderId: string;
  userId: string;
  qty: number;
  abandoned: boolean;
}

export interface ReceiptJobData {
  orderId: string;
  userId: string;
  qty: number;
  shouldFailOnce: boolean;
  shouldDeadLetter: boolean;
}

export type OrderTaskJobData = PaymentTimeoutJobData | ReceiptJobData;

export const orderTasksQueue = new Queue<OrderTaskJobData>(ORDER_TASKS_QUEUE, {
  connection: redisConnectionOptions,
  defaultJobOptions: {
    attempts: 3,
    backoff: {
      type: 'exponential',
      delay: 2000,
    },
    removeOnComplete: {
      age: 300,
      count: 200,
    },
    removeOnFail: {
      age: 600,
      count: 100,
    },
  },
});

export async function enqueuePaymentTimeout(
  data: PaymentTimeoutJobData,
  delayMs = 15000
): Promise<string | undefined> {
  const job = await orderTasksQueue.add('payment-timeout', data, {
    jobId: `timeout-${data.orderId}`,
    delay: delayMs,
    attempts: 1,
  });
  return job.id;
}

export async function enqueueReceiptJob(data: ReceiptJobData): Promise<string | undefined> {
  const job = await orderTasksQueue.add('send-receipt', data, {
    jobId: `receipt-${data.orderId}`,
    attempts: 3,
    backoff: {
      type: 'exponential',
      delay: 2000,
    },
  });
  return job.id;
}

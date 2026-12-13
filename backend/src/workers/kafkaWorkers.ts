import {
  ANALYTICS_GROUP_ID,
  NOTIFICATION_GROUP_ID,
  ORDER_EVENTS_TOPIC,
  analyticsConsumer,
  notificationConsumer,
  type OrderConfirmedEvent,
} from '../infra/kafka.js';
import { publishTelemetryEvent } from '../infra/redis.js';

export interface PartitionRoutingLog {
  orderId: string;
  userId: string;
  partition: number;
  offset: string;
  timestamp: number;
}

let notificationPaused = false;
let workersStarted = false;
let analyticsProcessed = 0;
let notificationProcessed = 0;
const recentPartitionEvents: PartitionRoutingLog[] = [];

export function isNotificationConsumerPaused(): boolean {
  return notificationPaused;
}

export function getKafkaWorkerStats() {
  return {
    notificationPaused,
    analyticsProcessed,
    notificationProcessed,
    recentEvents: recentPartitionEvents.slice(0, 12),
  };
}

export function resetKafkaWorkerCounters(): void {
  analyticsProcessed = 0;
  notificationProcessed = 0;
  recentPartitionEvents.length = 0;
}

export function recordProducedPartitionEvent(entry: PartitionRoutingLog): void {
  recentPartitionEvents.unshift(entry);
  if (recentPartitionEvents.length > 24) {
    recentPartitionEvents.length = 24;
  }
}

export async function toggleNotificationConsumer(): Promise<boolean> {
  notificationPaused = !notificationPaused;

  if (workersStarted) {
    if (notificationPaused) {
      notificationConsumer.pause([{ topic: ORDER_EVENTS_TOPIC }]);
    } else {
      notificationConsumer.resume([{ topic: ORDER_EVENTS_TOPIC }]);
    }
  }

  await publishTelemetryEvent({
    type: 'system',
    timestamp: Date.now(),
    message: notificationPaused
      ? `KAFKA ${NOTIFICATION_GROUP_ID} PAUSED (LAG ACCUMULATING)`
      : `KAFKA ${NOTIFICATION_GROUP_ID} RESUMED (DRAINING LAG)`,
    meta: { notificationPaused },
  });

  return notificationPaused;
}

export async function startKafkaWorkers(): Promise<void> {
  if (workersStarted) return;

  await analyticsConsumer.connect();
  await analyticsConsumer.subscribe({
    topic: ORDER_EVENTS_TOPIC,
    fromBeginning: false,
  });

  await notificationConsumer.connect();
  await notificationConsumer.subscribe({
    topic: ORDER_EVENTS_TOPIC,
    fromBeginning: false,
  });

  // Group 1: analytics-group (instant processing, commits immediately)
  await analyticsConsumer.run({
    autoCommitInterval: 400,
    eachMessage: async ({ partition, message }) => {
      analyticsProcessed += 1;
      let parsed: OrderConfirmedEvent | null = null;
      try {
        parsed = message.value ? (JSON.parse(message.value.toString()) as OrderConfirmedEvent) : null;
      } catch {
        parsed = null;
      }

      if (parsed) {
        recordProducedPartitionEvent({
          orderId: parsed.orderId,
          userId: parsed.userId,
          partition,
          offset: message.offset,
          timestamp: Date.now(),
        });
      }

      void publishTelemetryEvent({
        type: 'kafka_consumed',
        timestamp: Date.now(),
        message: `${ANALYTICS_GROUP_ID} P${partition}@${message.offset}`,
        meta: { group: ANALYTICS_GROUP_ID, partition, offset: message.offset },
      });
    },
  });

  // Group 2: notification-group (800ms simulated latency so consumer lag is clearly visible)
  await notificationConsumer.run({
    autoCommitInterval: 400,
    eachMessage: async ({ partition, message }) => {
      // If user toggled pause mid-batch, pause cleanly until resumed
      while (notificationPaused) {
        await new Promise((resolve) => setTimeout(resolve, 150));
      }

      await new Promise((resolve) => setTimeout(resolve, 800));
      notificationProcessed += 1;

      void publishTelemetryEvent({
        type: 'kafka_consumed',
        timestamp: Date.now(),
        message: `${NOTIFICATION_GROUP_ID} P${partition}@${message.offset} (800ms)`,
        meta: { group: NOTIFICATION_GROUP_ID, partition, offset: message.offset },
      });
    },
  });

  workersStarted = true;
}

export async function stopKafkaWorkers(): Promise<void> {
  if (!workersStarted) return;
  workersStarted = false;
  await Promise.allSettled([
    analyticsConsumer.disconnect(),
    notificationConsumer.disconnect(),
  ]);
}

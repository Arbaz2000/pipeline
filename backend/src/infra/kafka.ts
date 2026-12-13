import { Kafka, logLevel, type Admin, type Consumer, type Producer } from 'kafkajs';

export const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || 'localhost:9092')
  .split(',')
  .map((b) => b.trim())
  .filter(Boolean);

export const ORDER_EVENTS_TOPIC = 'order-events';
export const ORDER_EVENTS_PARTITIONS = 3;
export const ANALYTICS_GROUP_ID = 'analytics-group';
export const NOTIFICATION_GROUP_ID = 'notification-group';

export const kafka = new Kafka({
  clientId: 'pulsestream-engine',
  brokers: KAFKA_BROKERS,
  logLevel: logLevel.WARN,
  retry: {
    initialRetryTime: 300,
    retries: 10,
  },
});

export const kafkaAdmin: Admin = kafka.admin();
export const kafkaProducer: Producer = kafka.producer({
  allowAutoTopicCreation: true,
});
export const analyticsConsumer: Consumer = kafka.consumer({
  groupId: ANALYTICS_GROUP_ID,
});
export const notificationConsumer: Consumer = kafka.consumer({
  groupId: NOTIFICATION_GROUP_ID,
});

/**
 * Deterministic FNV-1a hash mapping userId -> partition [0, 1, 2].
 * Guarantees per-user event ordering across Kafka partitions.
 */
export function partitionForUser(userId: string): number {
  let hash = 0x811c9dc5;
  for (let i = 0; i < userId.length; i += 1) {
    hash ^= userId.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193);
  }
  return (hash >>> 0) % ORDER_EVENTS_PARTITIONS;
}

export interface OrderConfirmedEvent {
  orderId: string;
  userId: string;
  qty: number;
  remainingStock: number;
  partition: number;
  timestamp: number;
}

let kafkaReady = false;

export function isKafkaReady(): boolean {
  return kafkaReady;
}

export async function initKafkaInfra(): Promise<void> {
  await kafkaAdmin.connect();

  const existingTopics = await kafkaAdmin.listTopics();
  if (!existingTopics.includes(ORDER_EVENTS_TOPIC)) {
    await kafkaAdmin.createTopics({
      waitForLeaders: true,
      topics: [
        {
          topic: ORDER_EVENTS_TOPIC,
          numPartitions: ORDER_EVENTS_PARTITIONS,
          replicationFactor: 1,
        },
      ],
    });
  }

  await kafkaProducer.connect();
  kafkaReady = true;
}

export async function produceOrderConfirmed(
  event: Omit<OrderConfirmedEvent, 'partition'>
): Promise<OrderConfirmedEvent> {
  const partition = partitionForUser(event.userId);
  const fullEvent: OrderConfirmedEvent = { ...event, partition };

  await kafkaProducer.send({
    topic: ORDER_EVENTS_TOPIC,
    messages: [
      {
        key: event.userId,
        partition,
        value: JSON.stringify(fullEvent),
      },
    ],
  });

  return fullEvent;
}

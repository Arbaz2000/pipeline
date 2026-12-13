export interface RedisKeyEntry {
  key: string;
  type: string;
  ttl: number;
  preview: string;
}

export interface BullMQJobPreview {
  id: string;
  name: string;
  state: 'wait' | 'active' | 'delayed' | 'completed' | 'failed';
  orderId: string;
  attemptsMade: number;
  maxAttempts: number;
  delayUntil: number | null;
  failedReason: string | null;
}

export interface KafkaPartitionTelemetry {
  partition: number;
  low: number;
  high: number;
  analyticsOffset: number;
  analyticsLag: number;
  notificationOffset: number;
  notificationLag: number;
}

export interface PartitionRoutingLog {
  orderId: string;
  userId: string;
  partition: number;
  offset: string;
  timestamp: number;
}

export interface SimulatorStats {
  totalRequests: number;
  reserved: number;
  confirmed: number;
  abandoned: number;
  outOfStock: number;
  rateLimited: number;
  lockTimeouts: number;
}

export interface TelemetrySnapshot {
  timestamp: number;
  health: {
    redisConnected: boolean;
    kafkaConnected: boolean;
  };
  redis: {
    stock: number;
    lockActive: boolean;
    lockTtlMs: number;
    memoryUsedKb: number;
    memoryPeakKb: number;
    maxMemoryKb: number;
    keyCount: number;
    keys: RedisKeyEntry[];
  };
  bullmq: {
    counts: {
      wait: number;
      active: number;
      delayed: number;
      completed: number;
      failed: number;
    };
    delayedJobs: BullMQJobPreview[];
    activeJobs: BullMQJobPreview[];
    failedJobs: BullMQJobPreview[];
  };
  kafka: {
    topic: string;
    partitions: KafkaPartitionTelemetry[];
    notificationPaused: boolean;
    analyticsProcessed: number;
    notificationProcessed: number;
    totalAnalyticsLag: number;
    totalNotificationLag: number;
    recentEvents: PartitionRoutingLog[];
  };
  simulator: {
    trafficRunning: boolean;
    burstActive: boolean;
    stats: SimulatorStats;
  };
}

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

import type { Server as SocketIOServer } from 'socket.io';
import {
  LOCK_KEY,
  STOCK_KEY,
  TELEMETRY_CHANNEL,
  redis,
  redisSub,
  type TelemetryEvent,
} from '../infra/redis.js';
import { orderTasksQueue } from '../infra/bullmq.js';
import {
  ANALYTICS_GROUP_ID,
  NOTIFICATION_GROUP_ID,
  ORDER_EVENTS_PARTITIONS,
  ORDER_EVENTS_TOPIC,
  isKafkaReady,
  kafkaAdmin,
} from '../infra/kafka.js';
import {
  getKafkaWorkerStats,
  type PartitionRoutingLog,
} from '../workers/kafkaWorkers.js';
import { getSimulatorState, type SimulatorStats } from '../simulator/trafficGenerator.js';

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

let latestSnapshot: TelemetrySnapshot | null = null;
let pollTimer: NodeJS.Timeout | null = null;
let polling = false;

export function getLatestSnapshot(): TelemetrySnapshot | null {
  return latestSnapshot;
}

function parseInfoMemory(infoStr: string): {
  usedKb: number;
  peakKb: number;
  maxKb: number;
} {
  const getVal = (field: string): number => {
    const match = infoStr.match(new RegExp(`^${field}:(\\d+)`, 'm'));
    return match ? Math.round(Number(match[1]) / 1024) : 0;
  };
  return {
    usedKb: getVal('used_memory'),
    peakKb: getVal('used_memory_peak'),
    maxKb: getVal('maxmemory') || 131072,
  };
}

async function inspectRedis() {
  const [stockRaw, lockPttl, infoMemory, dbSize] = await Promise.all([
    redis.get(STOCK_KEY),
    redis.pttl(LOCK_KEY),
    redis.info('memory'),
    redis.dbsize(),
  ]);

  const mem = parseInfoMemory(infoMemory);

  // SCAN up to 45 keys for the live keyspace viewport
  const foundKeys: string[] = [];
  let cursor = '0';
  let iterations = 0;
  do {
    const [nextCursor, batch] = await redis.scan(cursor, 'COUNT', 30);
    cursor = nextCursor;
    for (const k of batch) {
      foundKeys.push(k);
      if (foundKeys.length >= 45) break;
    }
    iterations += 1;
  } while (cursor !== '0' && foundKeys.length < 45 && iterations < 5);

  // Prioritize key system keys at the top
  foundKeys.sort((a, b) => {
    const rank = (k: string) => {
      if (k === LOCK_KEY) return 0;
      if (k === STOCK_KEY) return 1;
      if (k.startsWith('bull:order-tasks:delayed')) return 2;
      if (k.startsWith('bull:order-tasks:')) return 3;
      if (k.startsWith('rate:user:')) return 4;
      if (k.startsWith('order:')) return 5;
      return 6;
    };
    const diff = rank(a) - rank(b);
    return diff !== 0 ? diff : a.localeCompare(b);
  });

  const keysToInspect = foundKeys.slice(0, 24);
  const keys: RedisKeyEntry[] = [];

  if (keysToInspect.length > 0) {
    const metaPipe = redis.pipeline();
    for (const key of keysToInspect) {
      metaPipe.type(key);
      metaPipe.ttl(key);
    }
    const metaRes = await metaPipe.exec();

    const types: string[] = [];
    const ttls: number[] = [];
    const valPipe = redis.pipeline();

    keysToInspect.forEach((key, idx) => {
      const type = String(metaRes?.[idx * 2]?.[1] ?? 'unknown');
      const ttl = Number(metaRes?.[idx * 2 + 1]?.[1] ?? -1);
      types.push(type);
      ttls.push(ttl);

      if (type === 'string') {
        valPipe.get(key);
      } else if (type === 'zset') {
        valPipe.zcard(key);
      } else if (type === 'hash') {
        valPipe.hlen(key);
      } else if (type === 'list') {
        valPipe.llen(key);
      } else if (type === 'set') {
        valPipe.scard(key);
      } else {
        valPipe.strlen(key);
      }
    });

    const valRes = await valPipe.exec();

    keysToInspect.forEach((key, idx) => {
      const type = types[idx];
      const rawVal = valRes?.[idx]?.[1];
      let preview = '';
      if (type === 'string') {
        const str = String(rawVal ?? '');
        preview = str.length > 22 ? `${str.slice(0, 19)}...` : str;
      } else if (type === 'zset') {
        preview = `ZCARD=${Number(rawVal ?? 0)}`;
      } else if (type === 'hash') {
        preview = `FIELDS=${Number(rawVal ?? 0)}`;
      } else if (type === 'list') {
        preview = `LEN=${Number(rawVal ?? 0)}`;
      } else if (type === 'set') {
        preview = `CARD=${Number(rawVal ?? 0)}`;
      } else {
        preview = type.toUpperCase();
      }

      keys.push({
        key,
        type: type.toUpperCase(),
        ttl: ttls[idx],
        preview,
      });
    });
  }

  return {
    stock: stockRaw !== null ? Number(stockRaw) : 0,
    lockActive: lockPttl > 0,
    lockTtlMs: lockPttl > 0 ? lockPttl : 0,
    memoryUsedKb: mem.usedKb,
    memoryPeakKb: mem.peakKb,
    maxMemoryKb: mem.maxKb,
    keyCount: dbSize,
    keys,
  };
}

async function inspectBullMQ() {
  const [counts, delayedList, activeList, failedList] = await Promise.all([
    orderTasksQueue.getJobCounts('wait', 'active', 'delayed', 'completed', 'failed'),
    orderTasksQueue.getJobs(['delayed'], 0, 7, true),
    orderTasksQueue.getJobs(['active'], 0, 5, true),
    orderTasksQueue.getJobs(['failed'], 0, 5, false),
  ]);

  const mapJob = (
    job: Awaited<ReturnType<typeof orderTasksQueue.getJobs>>[number],
    state: BullMQJobPreview['state']
  ): BullMQJobPreview => {
    const delayUntil =
      state === 'delayed' && job.delay && job.timestamp
        ? job.timestamp + job.delay
        : null;
    return {
      id: String(job.id ?? 'unknown'),
      name: job.name,
      state,
      orderId: String((job.data as { orderId?: string } | undefined)?.orderId ?? job.id ?? ''),
      attemptsMade: job.attemptsMade,
      maxAttempts: job.opts.attempts ?? 3,
      delayUntil,
      failedReason: job.failedReason ?? null,
    };
  };

  return {
    counts: {
      wait: counts.wait ?? 0,
      active: counts.active ?? 0,
      delayed: counts.delayed ?? 0,
      completed: counts.completed ?? 0,
      failed: counts.failed ?? 0,
    },
    delayedJobs: delayedList.map((j) => mapJob(j, 'delayed')),
    activeJobs: activeList.map((j) => mapJob(j, 'active')),
    failedJobs: failedList.map((j) => mapJob(j, 'failed')),
  };
}

async function inspectKafka() {
  const workerStats = getKafkaWorkerStats();

  const emptyPartitions: KafkaPartitionTelemetry[] = Array.from(
    { length: ORDER_EVENTS_PARTITIONS },
    (_, p) => ({
      partition: p,
      low: 0,
      high: 0,
      analyticsOffset: 0,
      analyticsLag: 0,
      notificationOffset: 0,
      notificationLag: 0,
    })
  );

  if (!isKafkaReady()) {
    return {
      topic: ORDER_EVENTS_TOPIC,
      partitions: emptyPartitions,
      notificationPaused: workerStats.notificationPaused,
      analyticsProcessed: workerStats.analyticsProcessed,
      notificationProcessed: workerStats.notificationProcessed,
      totalAnalyticsLag: 0,
      totalNotificationLag: 0,
      recentEvents: workerStats.recentEvents,
    };
  }

  try {
    const [topicOffsets, analyticsGroupOffsets, notificationGroupOffsets] =
      await Promise.all([
        kafkaAdmin.fetchTopicOffsets(ORDER_EVENTS_TOPIC),
        kafkaAdmin.fetchOffsets({
          groupId: ANALYTICS_GROUP_ID,
          topics: [ORDER_EVENTS_TOPIC],
        }),
        kafkaAdmin.fetchOffsets({
          groupId: NOTIFICATION_GROUP_ID,
          topics: [ORDER_EVENTS_TOPIC],
        }),
      ]);

    const extractGroupMap = (
      res: Awaited<ReturnType<typeof kafkaAdmin.fetchOffsets>>
    ): Map<number, number> => {
      const map = new Map<number, number>();
      const topicEntry = res.find((t) => t.topic === ORDER_EVENTS_TOPIC);
      for (const p of topicEntry?.partitions ?? []) {
        const parsed = Number(p.offset);
        map.set(p.partition, Number.isFinite(parsed) && parsed >= 0 ? parsed : 0);
      }
      return map;
    };

    const analyticsMap = extractGroupMap(analyticsGroupOffsets);
    const notificationMap = extractGroupMap(notificationGroupOffsets);

    let totalAnalyticsLag = 0;
    let totalNotificationLag = 0;

    const partitions: KafkaPartitionTelemetry[] = topicOffsets
      .map((po) => {
        const high = Number(po.high) || 0;
        const low = Number(po.low) || 0;
        const aOff = analyticsMap.get(po.partition) ?? 0;
        const nOff = notificationMap.get(po.partition) ?? 0;
        const aLag = Math.max(0, high - aOff);
        const nLag = Math.max(0, high - nOff);
        totalAnalyticsLag += aLag;
        totalNotificationLag += nLag;
        return {
          partition: po.partition,
          low,
          high,
          analyticsOffset: aOff,
          analyticsLag: aLag,
          notificationOffset: nOff,
          notificationLag: nLag,
        };
      })
      .sort((a, b) => a.partition - b.partition);

    return {
      topic: ORDER_EVENTS_TOPIC,
      partitions: partitions.length > 0 ? partitions : emptyPartitions,
      notificationPaused: workerStats.notificationPaused,
      analyticsProcessed: workerStats.analyticsProcessed,
      notificationProcessed: workerStats.notificationProcessed,
      totalAnalyticsLag,
      totalNotificationLag,
      recentEvents: workerStats.recentEvents,
    };
  } catch {
    return {
      topic: ORDER_EVENTS_TOPIC,
      partitions: emptyPartitions,
      notificationPaused: workerStats.notificationPaused,
      analyticsProcessed: workerStats.analyticsProcessed,
      notificationProcessed: workerStats.notificationProcessed,
      totalAnalyticsLag: 0,
      totalNotificationLag: 0,
      recentEvents: workerStats.recentEvents,
    };
  }
}

export async function collectTelemetrySnapshot(): Promise<TelemetrySnapshot> {
  let redisConnected = false;
  let redisData: TelemetrySnapshot['redis'] = {
    stock: 0,
    lockActive: false,
    lockTtlMs: 0,
    memoryUsedKb: 0,
    memoryPeakKb: 0,
    maxMemoryKb: 131072,
    keyCount: 0,
    keys: [],
  };
  let bullmqData: TelemetrySnapshot['bullmq'] = {
    counts: { wait: 0, active: 0, delayed: 0, completed: 0, failed: 0 },
    delayedJobs: [],
    activeJobs: [],
    failedJobs: [],
  };

  try {
    const [r, b] = await Promise.all([inspectRedis(), inspectBullMQ()]);
    redisConnected = true;
    redisData = r;
    bullmqData = b;
  } catch {
    redisConnected = false;
  }

  const kafkaData = await inspectKafka();
  const simState = getSimulatorState();

  const snapshot: TelemetrySnapshot = {
    timestamp: Date.now(),
    health: {
      redisConnected,
      kafkaConnected: isKafkaReady(),
    },
    redis: redisData,
    bullmq: bullmqData,
    kafka: kafkaData,
    simulator: simState,
  };

  latestSnapshot = snapshot;
  return snapshot;
}

export async function startInspector(io: SocketIOServer): Promise<void> {
  // Relay Redis Pub/Sub real-time state transitions straight to Socket.io clients
  await redisSub.subscribe(TELEMETRY_CHANNEL);
  redisSub.on('message', (channel, message) => {
    if (channel !== TELEMETRY_CHANNEL) return;
    try {
      const event = JSON.parse(message) as TelemetryEvent;
      io.emit('telemetry:event', event);
    } catch {
      // Ignore malformed message
    }
  });

  // Poll internals every 500ms without overlap
  const tick = async () => {
    if (polling) return;
    polling = true;
    try {
      const snapshot = await collectTelemetrySnapshot();
      io.emit('telemetry:snapshot', snapshot);
    } catch {
      // Resilient loop
    } finally {
      polling = false;
    }
  };

  await tick();
  pollTimer = setInterval(() => {
    void tick();
  }, 500);
}

export async function stopInspector(): Promise<void> {
  if (pollTimer) {
    clearInterval(pollTimer);
    pollTimer = null;
  }
  await redisSub.unsubscribe(TELEMETRY_CHANNEL).catch(() => {});
}

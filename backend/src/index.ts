import Fastify from 'fastify';
import cors from '@fastify/cors';
import { Server as SocketIOServer } from 'socket.io';
import { initRedisState, redis, redisSub } from './infra/redis.js';
import { initKafkaInfra, kafkaAdmin, kafkaProducer } from './infra/kafka.js';
import { orderTasksQueue } from './infra/bullmq.js';
import { startBullMQWorker, stopBullMQWorker } from './workers/bullmqWorker.js';
import { startKafkaWorkers, stopKafkaWorkers } from './workers/kafkaWorkers.js';
import {
  collectTelemetrySnapshot,
  getLatestSnapshot,
  startInspector,
  stopInspector,
} from './inspector/inspector.js';
import {
  processCheckout,
  resetSimulationStock,
  runFlashBurst,
  startTrafficSimulator,
  stopTrafficSimulator,
  toggleConsumerGroup,
} from './simulator/trafficGenerator.js';

const PORT = Number(process.env.PORT || 4000);
const HOST = process.env.HOST || '0.0.0.0';
const CORS_ORIGIN = process.env.CORS_ORIGIN || '*';

const fastify = Fastify({ logger: true });

await fastify.register(cors, {
  origin: CORS_ORIGIN === '*' ? true : CORS_ORIGIN,
  methods: ['GET', 'POST', 'OPTIONS'],
});

// REST API Endpoints
fastify.get('/health', async () => {
  const snap = getLatestSnapshot();
  return {
    status: 'ok',
    redisConnected: snap?.health.redisConnected ?? false,
    kafkaConnected: snap?.health.kafkaConnected ?? false,
    timestamp: Date.now(),
  };
});

fastify.get('/telemetry/snapshot', async () => {
  return getLatestSnapshot() ?? (await collectTelemetrySnapshot());
});

fastify.post<{ Body?: { userId?: string; qty?: number } }>(
  '/orders/checkout',
  async (request) => {
    const userId = request.body?.userId || 'usr_manual';
    const qty = Math.max(1, Math.min(5, Number(request.body?.qty || 1)));
    return processCheckout({ userId, qty, holdLockMs: 25 });
  }
);

fastify.post('/sim/start', async () => {
  const running = startTrafficSimulator();
  return { trafficRunning: running };
});

fastify.post('/sim/stop', async () => {
  const running = stopTrafficSimulator();
  return { trafficRunning: running };
});

fastify.post('/sim/burst', async () => {
  // Fire 100 concurrent checkout requests and return immediately with summary
  return runFlashBurst(100);
});

fastify.post('/sim/toggle-consumer', async () => {
  return toggleConsumerGroup();
});

fastify.post('/sim/reset', async () => {
  return resetSimulationStock(100);
});

async function connectKafkaWithRetry(): Promise<void> {
  let attempt = 0;
  while (true) {
    attempt += 1;
    try {
      await initKafkaInfra();
      await startKafkaWorkers();
      fastify.log.info('Kafka producer, topic (3 partitions), and consumer groups ready');
      return;
    } catch (err) {
      const waitMs = Math.min(attempt * 2000, 10000);
      fastify.log.warn(
        { err: err instanceof Error ? err.message : String(err), attempt, waitMs },
        'Kafka not ready yet; retrying...'
      );
      await new Promise((resolve) => setTimeout(resolve, waitMs));
    }
  }
}

async function bootstrap() {
  await fastify.listen({ port: PORT, host: HOST });

  const io = new SocketIOServer(fastify.server, {
    cors: {
      origin: CORS_ORIGIN === '*' ? true : CORS_ORIGIN,
      methods: ['GET', 'POST'],
    },
  });

  io.on('connection', (socket) => {
    const snap = getLatestSnapshot();
    if (snap) {
      socket.emit('telemetry:snapshot', snap);
    }
  });

  // Initialize Redis state & Lua script
  try {
    await initRedisState();
    startBullMQWorker();
    fastify.log.info('Redis Lua script & BullMQ worker initialized');
  } catch (err) {
    fastify.log.error({ err }, 'Initial Redis setup failed; inspector will retry');
  }

  // Start internals inspector immediately so UI connects without waiting for Kafka
  await startInspector(io);

  // Connect Kafka in background with automatic retries (handles KRaft boot latency)
  void connectKafkaWithRetry();

  const shutdown = async () => {
    fastify.log.info('Shutting down PulseStream engine...');
    stopTrafficSimulator();
    await stopInspector();
    await stopBullMQWorker();
    await stopKafkaWorkers();
    await Promise.allSettled([
      orderTasksQueue.close(),
      kafkaProducer.disconnect(),
      kafkaAdmin.disconnect(),
      redis.quit(),
      redisSub.quit(),
      io.close(),
      fastify.close(),
    ]);
    process.exit(0);
  };

  process.on('SIGINT', () => void shutdown());
  process.on('SIGTERM', () => void shutdown());
}

void bootstrap();

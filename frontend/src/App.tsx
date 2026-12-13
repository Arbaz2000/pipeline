import { useCallback, useEffect, useRef, useState } from 'react';
import { io } from 'socket.io-client';
import type { TelemetryEvent, TelemetrySnapshot } from './types/telemetry';
import { WatchClock } from './components/WatchClock';
import { RedisViewport } from './components/RedisViewport';
import { BullMQViewport } from './components/BullMQViewport';
import { KafkaViewport } from './components/KafkaViewport';

const API_BASE = (import.meta.env.VITE_API_URL as string | undefined) || '';

const INITIAL_SNAPSHOT: TelemetrySnapshot = {
  timestamp: Date.now(),
  health: {
    redisConnected: false,
    kafkaConnected: false,
  },
  redis: {
    stock: 100,
    lockActive: false,
    lockTtlMs: 0,
    memoryUsedKb: 0,
    memoryPeakKb: 0,
    maxMemoryKb: 131072,
    keyCount: 0,
    keys: [],
  },
  bullmq: {
    counts: { wait: 0, active: 0, delayed: 0, completed: 0, failed: 0 },
    delayedJobs: [],
    activeJobs: [],
    failedJobs: [],
  },
  kafka: {
    topic: 'order-events',
    partitions: [
      { partition: 0, low: 0, high: 0, analyticsOffset: 0, analyticsLag: 0, notificationOffset: 0, notificationLag: 0 },
      { partition: 1, low: 0, high: 0, analyticsOffset: 0, analyticsLag: 0, notificationOffset: 0, notificationLag: 0 },
      { partition: 2, low: 0, high: 0, analyticsOffset: 0, analyticsLag: 0, notificationOffset: 0, notificationLag: 0 },
    ],
    notificationPaused: false,
    analyticsProcessed: 0,
    notificationProcessed: 0,
    totalAnalyticsLag: 0,
    totalNotificationLag: 0,
    recentEvents: [],
  },
  simulator: {
    trafficRunning: false,
    burstActive: false,
    stats: {
      totalRequests: 0,
      reserved: 0,
      confirmed: 0,
      abandoned: 0,
      outOfStock: 0,
      rateLimited: 0,
      lockTimeouts: 0,
    },
  },
};

export function App() {
  const [snapshot, setSnapshot] = useState<TelemetrySnapshot>(INITIAL_SNAPSHOT);
  const [socketConnected, setSocketConnected] = useState(false);
  const [redisBacklight, setRedisBacklight] = useState(false);
  const [events, setEvents] = useState<TelemetryEvent[]>([]);
  const [busyAction, setBusyAction] = useState<string | null>(null);
  const [statusAnnouncement, setStatusAnnouncement] = useState('');

  const flashTimerRef = useRef<number | null>(null);

  const triggerRedisBacklight = useCallback(() => {
    setRedisBacklight(true);
    if (flashTimerRef.current !== null) {
      window.clearTimeout(flashTimerRef.current);
    }
    flashTimerRef.current = window.setTimeout(() => {
      setRedisBacklight(false);
      flashTimerRef.current = null;
    }, 150);
  }, []);

  useEffect(() => {
    // Initial snapshot fetch
    fetch(`${API_BASE}/telemetry/snapshot`)
      .then((res) => (res.ok ? res.json() : null))
      .then((data: TelemetrySnapshot | null) => {
        if (data) setSnapshot(data);
      })
      .catch(() => {});

    const socket = io(API_BASE || window.location.origin, {
      transports: ['websocket', 'polling'],
    });

    socket.on('connect', () => setSocketConnected(true));
    socket.on('disconnect', () => setSocketConnected(false));

    socket.on('telemetry:snapshot', (next: TelemetrySnapshot) => {
      setSnapshot(next);
    });

    socket.on('telemetry:event', (evt: TelemetryEvent) => {
      if (evt.type === 'lock_acquired') {
        triggerRedisBacklight();
      }
      setEvents((prev) => [evt, ...prev].slice(0, 14));
    });

    return () => {
      if (flashTimerRef.current !== null) {
        window.clearTimeout(flashTimerRef.current);
      }
      socket.disconnect();
    };
  }, [triggerRedisBacklight]);

  const callSimEndpoint = async (
    actionKey: string,
    path: string,
    announcement: string
  ) => {
    setBusyAction(actionKey);
    try {
      const res = await fetch(`${API_BASE}${path}`, { method: 'POST' });
      if (!res.ok) {
        setStatusAnnouncement(`Command failed: ${path}`);
      } else {
        setStatusAnnouncement(announcement);
      }
    } catch {
      setStatusAnnouncement(`Network error calling ${path}`);
    } finally {
      setBusyAction(null);
    }
  };

  const handleToggleTraffic = () => {
    if (snapshot.simulator.trafficRunning) {
      void callSimEndpoint('traffic', '/sim/stop', 'Random traffic simulator stopped.');
    } else {
      void callSimEndpoint('traffic', '/sim/start', 'Random traffic simulator started.');
    }
  };

  const handleFlashBurst = () => {
    triggerRedisBacklight();
    void callSimEndpoint(
      'burst',
      '/sim/burst',
      '100x concurrent flash-sale burst dispatched.'
    );
  };

  const handleToggleConsumer = () => {
    const nextState = snapshot.kafka.notificationPaused ? 'resumed' : 'paused';
    void callSimEndpoint(
      'consumer',
      '/sim/toggle-consumer',
      `Kafka notification consumer group ${nextState}.`
    );
  };

  const handleResetStock = () => {
    void callSimEndpoint(
      'reset',
      '/sim/reset',
      'Stock reset to 100 and rate-limit keys cleared.'
    );
  };

  return (
    <div className="f91w-shell">
      <a href="#telemetry-modules" className="skip-link visually-hidden">
        Skip to telemetry modules
      </a>

      <div className="f91w-bezel">
        <div className="f91w-bezel-inner">
          {/* Top Bezel Header: Casio F-91W Silk-Screen + Live 24H Clock */}
          <header className="flex flex-wrap items-center justify-between gap-4 border-b border-[var(--bezel-line-blue)] pb-3">
            <div className="flex flex-col gap-1">
              <div className="flex flex-wrap items-center gap-2.5">
                <h1 className="m-0 text-base sm:text-lg font-bold uppercase tracking-[0.12em] text-[var(--bezel-text)]">
                  PULSESTREAM // MOD-593
                </h1>
                <span className="border border-[var(--bezel-line-blue)] px-1.5 py-0.5 text-[10px] font-bold uppercase tracking-[0.1em] text-[var(--bezel-text)]">
                  F-91W X-RAY
                </span>
                <span className="border border-[var(--bezel-line-gold)] px-1.5 py-0.5 text-[10px] font-bold uppercase tracking-[0.1em] text-[var(--bezel-line-gold)]">
                  ALARM CHRONOGRAPH
                </span>
              </div>
              <p className="m-0 text-[11px] uppercase tracking-[0.08em] text-[var(--bezel-text)]">
                REDIS LOCK &amp; LUA · BULLMQ ZSET STATE MACHINE · APACHE KAFKA KRAFT (3P)
              </p>
            </div>

            <div className="flex flex-wrap items-center gap-3">
              <div className="flex items-center gap-2 text-[10px] font-bold uppercase tracking-[0.08em]">
                <span className="border border-[var(--bezel-line-blue)] px-2 py-1">
                  WS:{socketConnected ? 'LINK' : 'WAIT'}
                </span>
                <span className="border border-[var(--bezel-line-blue)] px-2 py-1">
                  RDS:{snapshot.health.redisConnected ? 'OK' : '--'}
                </span>
                <span className="border border-[var(--bezel-line-blue)] px-2 py-1">
                  KFK:{snapshot.health.kafkaConnected ? 'OK' : '--'}
                </span>
              </div>
              <WatchClock />
            </div>
          </header>

          {/* Physical Watch Side-Pusher Controls */}
          <nav aria-label="Simulator hardware pushers" className="pusher-bar">
            <button
              type="button"
              className="f91w-pusher"
              onClick={handleFlashBurst}
              disabled={busyAction === 'burst' || snapshot.simulator.burstActive}
            >
              <span className="flex flex-col items-start leading-tight">
                <span className="text-[10px] text-[var(--bezel-line-gold)]">
                  ◀ LIGHT
                </span>
                <span className="text-xs font-bold">
                  {snapshot.simulator.burstActive ? 'BURSTING 100X...' : '100X FLASH BURST'}
                </span>
              </span>
              <span className="text-[10px] border border-[var(--bezel-line-blue)] px-1.5 py-0.5">
                SET NX
              </span>
            </button>

            <button
              type="button"
              className="f91w-pusher f91w-pusher-alert"
              aria-pressed={snapshot.kafka.notificationPaused}
              onClick={handleToggleConsumer}
              disabled={busyAction === 'consumer'}
            >
              <span className="flex flex-col items-start leading-tight">
                <span className="text-[10px] text-[var(--bezel-line-gold)]">
                  ◀ MODE
                </span>
                <span className="text-xs font-bold">
                  {snapshot.kafka.notificationPaused ? 'RESUME CONSUMER' : 'PAUSE CONSUMER'}
                </span>
              </span>
              <span className="text-[10px] border border-[var(--bezel-line-blue)] px-1.5 py-0.5">
                {snapshot.kafka.notificationPaused ? 'PAUSED' : 'ACTIVE'}
              </span>
            </button>

            <button
              type="button"
              className="f91w-pusher"
              onClick={handleResetStock}
              disabled={busyAction === 'reset'}
            >
              <span className="flex flex-col items-start leading-tight">
                <span className="text-[10px] text-[var(--bezel-line-gold)]">
                  ALARM ON-OFF ▶
                </span>
                <span className="text-xs font-bold">RESET STOCK [0100]</span>
              </span>
              <span className="text-[10px] border border-[var(--bezel-line-blue)] px-1.5 py-0.5">
                CLR
              </span>
            </button>

            <button
              type="button"
              className="f91w-pusher"
              aria-pressed={snapshot.simulator.trafficRunning}
              onClick={handleToggleTraffic}
              disabled={busyAction === 'traffic'}
            >
              <span className="flex flex-col items-start leading-tight">
                <span className="text-[10px] text-[var(--bezel-line-gold)]">
                  START / STOP ▶
                </span>
                <span className="text-xs font-bold">
                  {snapshot.simulator.trafficRunning ? 'STOP TRAFFIC' : 'START TRAFFIC'}
                </span>
              </span>
              <span className="text-[10px] border border-[var(--bezel-line-blue)] px-1.5 py-0.5">
                {snapshot.simulator.trafficRunning ? 'RUN' : 'IDLE'}
              </span>
            </button>
          </nav>

          {/* Main 3-Module Recessed Olive-Grey LCD Grid */}
          <main id="telemetry-modules" tabIndex={-1} className="modules-grid">
            <RedisViewport
              redis={snapshot.redis}
              stats={snapshot.simulator.stats}
              connected={snapshot.health.redisConnected}
              backlightOn={redisBacklight}
            />
            <BullMQViewport bullmq={snapshot.bullmq} />
            <KafkaViewport
              kafka={snapshot.kafka}
              connected={snapshot.health.kafkaConnected}
            />
          </main>

          {/* Bottom Recessed Serial Telemetry Bus & Bezel Engraving */}
          <footer className="flex flex-col gap-2 border-t border-[var(--bezel-line-gold)] pt-2.5">
            <div className="lcd-mini flex flex-col gap-1">
              <div className="flex items-center justify-between text-[10px] font-bold uppercase tracking-[0.08em]">
                <span>PUB/SUB TELEMETRY BUS (REDIS -&gt; SOCKET.IO)</span>
                <span>SYNC 500MS // LIVE PUSH</span>
              </div>
              <div className="flex items-center gap-3 overflow-x-auto lcd-scroller text-[11px] font-semibold py-0.5">
                {events.length === 0 ? (
                  <span>READY // PRESS START/STOP OR LIGHT (100X BURST) TO OBSERVE INTERNALS</span>
                ) : (
                  events.slice(0, 4).map((evt, idx) => (
                    <span
                      key={`${evt.timestamp}-${idx}`}
                      className={`shrink-0 ${
                        evt.type === 'bullmq_failed' || evt.type === 'stock_rejected'
                          ? 'text-[var(--lcd-alert)] font-bold'
                          : ''
                      }`}
                    >
                      [{new Date(evt.timestamp).toISOString().slice(11, 19)}] {evt.message}
                    </span>
                  ))
                )}
              </div>
            </div>

            <div className="flex flex-wrap items-center justify-between gap-2 text-[10px] uppercase tracking-[0.1em] text-[var(--bezel-text)]">
              <span>WATER RESIST // MODULE 593 TELEMETRY INSTRUMENT</span>
              <span className="text-[var(--bezel-line-gold)]">
                LITHIUM BATTERY CR2016 // AWS FREE TIER READY
              </span>
            </div>

            {/* Single centralized polite announcer for pusher actions */}
            <div className="visually-hidden" aria-live="polite" aria-atomic="true">
              {statusAnnouncement}
            </div>
          </footer>
        </div>
      </div>
    </div>
  );
}

export default App;

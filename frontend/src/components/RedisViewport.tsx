import type { SimulatorStats, TelemetrySnapshot } from '../types/telemetry';
import { SegmentDisplay, padDigits } from './SegmentDisplay';

interface RedisViewportProps {
  redis: TelemetrySnapshot['redis'];
  stats: SimulatorStats;
  connected: boolean;
  backlightOn: boolean;
}

export function RedisViewport({
  redis,
  stats,
  connected,
  backlightOn,
}: RedisViewportProps) {
  const isSoldOut = redis.stock <= 0;

  return (
    <section
      className={`lcd-viewport ${backlightOn ? 'lcd-viewport-lit' : ''}`}
      aria-labelledby="mod-redis-heading"
    >
      <div className="flex items-center justify-between gap-2">
        <h2
          id="mod-redis-heading"
          className="text-xs font-bold uppercase tracking-[0.08em] m-0"
        >
          MOD-01 // REDIS INTERNALS
        </h2>
        <div className="flex items-center gap-1.5">
          <span
            className={`lcd-tag ${
              redis.lockActive || backlightOn ? 'lcd-tag-solid' : ''
            }`}
          >
            {redis.lockActive || backlightOn ? 'LOCK:ACQ' : 'LOCK:IDLE'}
          </span>
          <span className={`lcd-tag ${connected ? 'lcd-tag-solid' : 'lcd-tag-alert'}`}>
            {connected ? 'ONLINE' : 'OFFLINE'}
          </span>
        </div>
      </div>

      <hr className="lcd-divider" />

      {/* Top 7-Segment Telemetry Strip */}
      <div className="grid grid-cols-3 gap-2">
        <div className="flex flex-col gap-1 border-r border-[var(--lcd-ink)] pr-2">
          <span className="text-[10px] font-bold uppercase tracking-[0.08em]">
            STOCK:ITEM_1
          </span>
          <SegmentDisplay
            value={padDigits(redis.stock, 4)}
            mask="8888"
            size="xl"
            alert={isSoldOut}
            label="Remaining stock"
          />
        </div>

        <div className="flex flex-col gap-1 border-r border-[var(--lcd-ink)] pr-2">
          <span className="text-[10px] font-bold uppercase tracking-[0.08em]">
            MEM (KB)
          </span>
          <SegmentDisplay
            value={padDigits(redis.memoryUsedKb, 4)}
            mask="8888"
            size="lg"
            label="Redis memory kilobytes"
          />
          <span className="text-[10px] font-semibold">
            PEAK {redis.memoryPeakKb}KB
          </span>
        </div>

        <div className="flex flex-col gap-1">
          <span className="text-[10px] font-bold uppercase tracking-[0.08em]">
            DB KEYS
          </span>
          <SegmentDisplay
            value={padDigits(redis.keyCount, 4)}
            mask="8888"
            size="lg"
            label="Redis key count"
          />
          <span className="text-[10px] font-semibold">
            TTL {redis.lockTtlMs > 0 ? `${redis.lockTtlMs}ms` : '--'}
          </span>
        </div>
      </div>

      <hr className="lcd-divider-soft" />

      {/* Lua Gate Counters */}
      <div className="grid grid-cols-4 gap-1 text-[10px] font-bold uppercase">
        <div className="border border-[var(--lcd-ink)] px-1.5 py-1 flex flex-col">
          <span>REQ</span>
          <span className="text-xs tabular-nums">{stats.totalRequests}</span>
        </div>
        <div className="border border-[var(--lcd-ink)] px-1.5 py-1 flex flex-col">
          <span>OK</span>
          <span className="text-xs tabular-nums">{stats.reserved}</span>
        </div>
        <div className="border border-[var(--lcd-ink)] px-1.5 py-1 flex flex-col">
          <span>0-STK</span>
          <span
            className={`text-xs tabular-nums ${
              stats.outOfStock > 0 ? 'text-[var(--lcd-alert)]' : ''
            }`}
          >
            {stats.outOfStock}
          </span>
        </div>
        <div className="border border-[var(--lcd-ink)] px-1.5 py-1 flex flex-col">
          <span>RATE</span>
          <span
            className={`text-xs tabular-nums ${
              stats.rateLimited > 0 ? 'text-[var(--lcd-alert)]' : ''
            }`}
          >
            {stats.rateLimited}
          </span>
        </div>
      </div>

      {/* Live SCAN + TTL Keyspace Table */}
      <div
        tabIndex={0}
        role="region"
        aria-labelledby="redis-keyspace-caption"
        className="lcd-table-wrapper lcd-scroller"
      >
        <table className="lcd-table">
          <caption id="redis-keyspace-caption">
            LIVE KEYSPACE (SCAN + TTL)
          </caption>
          <thead>
            <tr>
              <th scope="col">KEY</th>
              <th scope="col">TYPE</th>
              <th scope="col">TTL</th>
              <th scope="col">VAL</th>
            </tr>
          </thead>
          <tbody>
            {redis.keys.length === 0 ? (
              <tr>
                <td colSpan={4}>NO ACTIVE KEYS</td>
              </tr>
            ) : (
              redis.keys.map((entry) => (
                <tr key={entry.key}>
                  <th scope="row" title={entry.key}>
                    {entry.key}
                  </th>
                  <td>{entry.type}</td>
                  <td>{entry.ttl < 0 ? 'INF' : `${entry.ttl}s`}</td>
                  <td title={entry.preview}>{entry.preview}</td>
                </tr>
              ))
            )}
          </tbody>
        </table>
      </div>
    </section>
  );
}

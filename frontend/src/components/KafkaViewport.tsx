import type { TelemetrySnapshot } from '../types/telemetry';
import { SegmentDisplay, padDigits } from './SegmentDisplay';

interface KafkaViewportProps {
  kafka: TelemetrySnapshot['kafka'];
  connected: boolean;
}

const BAR_SEGMENTS = 16;

function ChimeBar({
  ratio,
  alert,
  label,
}: {
  ratio: number;
  alert?: boolean;
  label: string;
}) {
  const clamped = Math.max(0, Math.min(1, Number.isFinite(ratio) ? ratio : 0));
  const litCount = Math.round(clamped * BAR_SEGMENTS);

  return (
    <div
      className="chime-bar"
      role="progressbar"
      aria-label={label}
      aria-valuemin={0}
      aria-valuemax={100}
      aria-valuenow={Math.round(clamped * 100)}
    >
      {Array.from({ length: BAR_SEGMENTS }, (_, idx) => {
        const isOn = idx < litCount;
        return (
          <span
            key={idx}
            className={`chime-seg ${
              isOn ? (alert ? 'chime-seg-alert' : 'chime-seg-on') : ''
            }`}
          />
        );
      })}
    </div>
  );
}

export function KafkaViewport({ kafka, connected }: KafkaViewportProps) {
  const maxHigh = Math.max(1, ...kafka.partitions.map((p) => p.high));

  return (
    <section className="lcd-viewport" aria-labelledby="mod-kafka-heading">
      <div className="flex items-center justify-between gap-2">
        <h2
          id="mod-kafka-heading"
          className="text-xs font-bold uppercase tracking-[0.08em] m-0"
        >
          MOD-03 // KAFKA STREAM
        </h2>
        <div className="flex items-center gap-1.5">
          <span
            className={`lcd-tag ${
              kafka.notificationPaused ? 'lcd-tag-alert' : 'lcd-tag-solid'
            }`}
          >
            {kafka.notificationPaused ? 'NOTIFY:PAUSED' : 'NOTIFY:RUN'}
          </span>
          <span className={`lcd-tag ${connected ? 'lcd-tag-solid' : 'lcd-tag-alert'}`}>
            {connected ? 'KRAFT' : 'SYNC'}
          </span>
        </div>
      </div>

      <hr className="lcd-divider" />

      {/* Consumer Lag 7-Segment Header */}
      <div className="grid grid-cols-3 gap-2">
        <div className="flex flex-col gap-1 border-r border-[var(--lcd-ink)] pr-2">
          <span className="text-[10px] font-bold uppercase tracking-[0.08em]">
            ANALYTICS LAG
          </span>
          <SegmentDisplay
            value={padDigits(kafka.totalAnalyticsLag, 4)}
            mask="8888"
            size="lg"
            alert={kafka.totalAnalyticsLag > 0}
            label="Analytics consumer group lag"
          />
        </div>

        <div className="flex flex-col gap-1 border-r border-[var(--lcd-ink)] pr-2">
          <span className="text-[10px] font-bold uppercase tracking-[0.08em]">
            NOTIFY LAG
          </span>
          <SegmentDisplay
            value={padDigits(kafka.totalNotificationLag, 4)}
            mask="8888"
            size="lg"
            alert={kafka.totalNotificationLag > 0}
            label="Notification consumer group lag"
          />
        </div>

        <div className="flex flex-col gap-1">
          <span className="text-[10px] font-bold uppercase tracking-[0.08em]">
            TOPIC
          </span>
          <span className="text-xs font-bold uppercase tracking-[0.04em]">
            {kafka.topic}
          </span>
          <span className="text-[10px] font-semibold">3 PARTITIONS</span>
        </div>
      </div>

      <hr className="lcd-divider-soft" />

      {/* 3 Partition Watch-Chime Segmented Bars */}
      <div className="flex flex-col gap-2">
        {kafka.partitions.map((p) => {
          const hwmRatio = p.high > 0 ? p.high / maxHigh : 0;
          const analyticsRatio = p.high > 0 ? p.analyticsOffset / p.high : 0;
          const notifyRatio = p.high > 0 ? p.notificationOffset / p.high : 0;
          const hasNotifyLag = p.notificationLag > 0;

          return (
            <div
              key={p.partition}
              className="border border-[var(--lcd-ink)] p-2 flex flex-col gap-1.5"
            >
              <div className="flex items-center justify-between text-[10px] font-bold uppercase">
                <span>PARTITION [P{p.partition}]</span>
                <div className="flex items-center gap-2 tabular-nums">
                  <span>HWM:{padDigits(p.high, 4)}</span>
                  <span
                    className={
                      hasNotifyLag ? 'lcd-tag lcd-tag-alert' : 'lcd-tag'
                    }
                  >
                    LAG:{padDigits(p.notificationLag, 3)}
                  </span>
                </div>
              </div>

              {/* HWM Capacity Fill */}
              <div className="grid grid-cols-[64px_1fr_42px] items-center gap-2 text-[10px] font-bold tabular-nums">
                <span>PRODUCED</span>
                <ChimeBar ratio={hwmRatio} label={`Partition ${p.partition} high watermark`} />
                <span className="text-right">{p.high}</span>
              </div>

              {/* analytics-group (0ms) */}
              <div className="grid grid-cols-[64px_1fr_42px] items-center gap-2 text-[10px] font-bold tabular-nums">
                <span>ANALYTIC</span>
                <ChimeBar
                  ratio={analyticsRatio}
                  label={`Analytics group partition ${p.partition} offset`}
                />
                <span className="text-right">{p.analyticsOffset}</span>
              </div>

              {/* notification-group (800ms / pausable) */}
              <div className="grid grid-cols-[64px_1fr_42px] items-center gap-2 text-[10px] font-bold tabular-nums">
                <span className={hasNotifyLag ? 'text-[var(--lcd-alert)]' : ''}>
                  NOTIFY
                </span>
                <ChimeBar
                  ratio={notifyRatio}
                  alert={hasNotifyLag}
                  label={`Notification group partition ${p.partition} offset`}
                />
                <span
                  className={`text-right ${
                    hasNotifyLag ? 'text-[var(--lcd-alert)]' : ''
                  }`}
                >
                  {p.notificationOffset}
                </span>
              </div>
            </div>
          );
        })}
      </div>

      {/* Deterministic Partition Hashing Feed */}
      <div className="flex flex-col gap-1">
        <span className="text-[10px] font-bold uppercase tracking-[0.08em]">
          HASH ROUTING LOG (KEY: USERID -&gt; P0/P1/P2)
        </span>
        <div className="border border-[var(--lcd-ink)] max-h-[82px] lcd-scroller">
          {kafka.recentEvents.length === 0 ? (
            <div className="px-2 py-1.5 text-[10px] font-semibold">
              AWAITING PRODUCED ORDER-EVENTS...
            </div>
          ) : (
            <ul className="m-0 p-0 list-none divide-y divide-[var(--lcd-ghost)]">
              {kafka.recentEvents.slice(0, 6).map((evt, idx) => (
                <li
                  key={`${evt.orderId}-${evt.offset}-${idx}`}
                  className="px-2 py-1 flex items-center justify-between text-[10px] font-bold tabular-nums"
                >
                  <span>{evt.userId}</span>
                  <span>
                    -&gt; P{evt.partition} @{evt.offset}
                  </span>
                </li>
              ))}
            </ul>
          )}
        </div>
      </div>
    </section>
  );
}

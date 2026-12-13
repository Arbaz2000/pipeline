import { useEffect, useState } from 'react';
import type { TelemetrySnapshot } from '../types/telemetry';
import { SegmentDisplay, padDigits } from './SegmentDisplay';

interface BullMQViewportProps {
  bullmq: TelemetrySnapshot['bullmq'];
}

function formatCountdown(delayUntil: number | null, nowMs: number): string {
  if (!delayUntil) return '00:00';
  const remSec = Math.max(0, Math.ceil((delayUntil - nowMs) / 1000));
  const mins = Math.floor(remSec / 60);
  const secs = remSec % 60;
  return `${String(mins).padStart(2, '0')}:${String(secs).padStart(2, '0')}`;
}

export function BullMQViewport({ bullmq }: BullMQViewportProps) {
  const [nowMs, setNowMs] = useState(() => Date.now());

  useEffect(() => {
    const id = window.setInterval(() => setNowMs(Date.now()), 250);
    return () => window.clearInterval(id);
  }, []);

  const columns = [
    { key: 'wait', label: 'WAIT', count: bullmq.counts.wait, alert: false },
    { key: 'active', label: 'ACTV', count: bullmq.counts.active, alert: false },
    { key: 'delayed', label: 'DLAY', count: bullmq.counts.delayed, alert: false },
    { key: 'completed', label: 'DONE', count: bullmq.counts.completed, alert: false },
    {
      key: 'failed',
      label: 'FAIL',
      count: bullmq.counts.failed,
      alert: bullmq.counts.failed > 0,
    },
  ] as const;

  return (
    <section className="lcd-viewport" aria-labelledby="mod-bullmq-heading">
      <div className="flex items-center justify-between gap-2">
        <h2
          id="mod-bullmq-heading"
          className="text-xs font-bold uppercase tracking-[0.08em] m-0"
        >
          MOD-02 // BULLMQ QUEUE
        </h2>
        <span className="lcd-tag lcd-tag-solid">ORDER-TASKS</span>
      </div>

      <hr className="lcd-divider" />

      {/* 5-Column Flat LCD Kanban Matrix */}
      <div className="grid grid-cols-5 border border-[var(--lcd-ink)]">
        {columns.map((col, idx) => (
          <div
            key={col.key}
            className={`p-1.5 flex flex-col items-center gap-1 ${
              idx < columns.length - 1 ? 'border-r border-[var(--lcd-ink)]' : ''
            }`}
          >
            <span
              className={`text-[10px] font-bold uppercase tracking-[0.06em] ${
                col.alert ? 'text-[var(--lcd-alert)]' : ''
              }`}
            >
              {col.label}
            </span>
            <SegmentDisplay
              value={padDigits(col.count, 3)}
              mask="888"
              size="md"
              alert={col.alert}
              label={`BullMQ ${col.label} count`}
            />
          </div>
        ))}
      </div>

      {/* ZSET Delayed Countdown Timers */}
      <div className="flex flex-col gap-1.5">
        <div className="flex items-center justify-between text-[10px] font-bold uppercase tracking-[0.08em]">
          <span>ZSET TIMERS (BULL:ORDER-TASKS:DELAYED)</span>
          <span>15S / EXP BACKOFF</span>
        </div>

        <div className="border border-[var(--lcd-ink)] max-h-[150px] lcd-scroller">
          {bullmq.delayedJobs.length === 0 ? (
            <div className="px-2 py-2 text-[11px] font-semibold">
              NO DELAYED ZSET JOBS SCHEDULED
            </div>
          ) : (
            <ul className="m-0 p-0 list-none divide-y divide-[var(--lcd-ghost)]">
              {bullmq.delayedJobs.map((job) => (
                <li
                  key={job.id}
                  className="px-2 py-1.5 flex items-center justify-between gap-2 text-[11px]"
                >
                  <div className="flex flex-col min-w-0">
                    <span className="font-bold truncate">
                      {job.name.toUpperCase()} // {job.orderId}
                    </span>
                    <span className="text-[10px]">
                      TRY {job.attemptsMade}/{job.maxAttempts}
                      {job.attemptsMade > 0 ? ' [EXP BACKOFF]' : ' [ZSET SCORE]'}
                    </span>
                  </div>
                  <SegmentDisplay
                    value={formatCountdown(job.delayUntil, nowMs)}
                    mask="88:88"
                    size="sm"
                    label={`Countdown for ${job.orderId}`}
                  />
                </li>
              ))}
            </ul>
          )}
        </div>
      </div>

      {/* Active & Failed Dead-Letter Inspection */}
      <div className="flex flex-col gap-1.5">
        <div className="flex items-center justify-between text-[10px] font-bold uppercase tracking-[0.08em]">
          <span>WORKER STATE / DEAD-LETTER LOG</span>
          <span>MAX 3 TRIES</span>
        </div>

        <div className="border border-[var(--lcd-ink)] max-h-[130px] lcd-scroller">
          {bullmq.activeJobs.length === 0 && bullmq.failedJobs.length === 0 ? (
            <div className="px-2 py-2 text-[11px] font-semibold">
              WORKERS IDLE // 0 DEAD-LETTER FAULTS
            </div>
          ) : (
            <ul className="m-0 p-0 list-none divide-y divide-[var(--lcd-ghost)]">
              {bullmq.activeJobs.map((job) => (
                <li
                  key={`act-${job.id}`}
                  className="px-2 py-1 flex items-center justify-between gap-2 text-[11px]"
                >
                  <span className="font-bold truncate">
                    [RUN] {job.name} ({job.orderId})
                  </span>
                  <span className="lcd-tag lcd-tag-solid shrink-0">
                    {job.attemptsMade + 1}/{job.maxAttempts}
                  </span>
                </li>
              ))}
              {bullmq.failedJobs.map((job) => (
                <li
                  key={`fail-${job.id}`}
                  className="px-2 py-1 flex flex-col gap-0.5 text-[11px] text-[var(--lcd-alert)]"
                >
                  <div className="flex items-center justify-between gap-2">
                    <span className="font-bold truncate">
                      [DLQ] {job.orderId}
                    </span>
                    <span className="lcd-tag lcd-tag-alert shrink-0">
                      {job.attemptsMade}/{job.maxAttempts}
                    </span>
                  </div>
                  {job.failedReason && (
                    <span className="text-[10px] font-semibold truncate">
                      {job.failedReason}
                    </span>
                  )}
                </li>
              ))}
            </ul>
          )}
        </div>
      </div>
    </section>
  );
}

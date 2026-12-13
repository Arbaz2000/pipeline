import { useEffect, useState } from 'react';
import { SegmentDisplay } from './SegmentDisplay';

type TimeZoneMode = 'IST' | 'UTC';

function formatClockParts(now: Date, mode: TimeZoneMode) {
  const timeZone = mode === 'UTC' ? 'UTC' : 'Asia/Kolkata';

  const timeParts = new Intl.DateTimeFormat('en-GB', {
    timeZone,
    hour: '2-digit',
    minute: '2-digit',
    second: '2-digit',
    hour12: false,
  }).formatToParts(now);

  const dateParts = new Intl.DateTimeFormat('en-US', {
    timeZone,
    weekday: 'short',
    day: '2-digit',
    month: 'short',
  }).formatToParts(now);

  const get = (parts: Intl.DateTimeFormatPart[], type: string) =>
    parts.find((p) => p.type === type)?.value ?? '--';

  const hh = get(timeParts, 'hour');
  const mm = get(timeParts, 'minute');
  const ss = get(timeParts, 'second');
  const weekday = get(dateParts, 'weekday').toUpperCase().slice(0, 2);
  const day = get(dateParts, 'day');
  const month = get(dateParts, 'month').toUpperCase();

  return {
    time: `${hh}:${mm}:${ss}`,
    dateStr: `${weekday} ${day} ${month}`,
  };
}

export function WatchClock() {
  const [zone, setZone] = useState<TimeZoneMode>('IST');
  const [now, setNow] = useState(() => new Date());

  useEffect(() => {
    const id = window.setInterval(() => setNow(new Date()), 500);
    return () => window.clearInterval(id);
  }, []);

  const { time, dateStr } = formatClockParts(now, zone);

  return (
    <div className="lcd-mini flex items-center gap-3">
      <div className="flex flex-col leading-none gap-1">
        <div className="flex items-center justify-between gap-2 text-[10px] font-bold tracking-[0.08em]">
          <span>24H</span>
          <span>{dateStr}</span>
        </div>
        <SegmentDisplay value={time} mask="88:88:88" size="md" label={`Clock (${zone})`} />
      </div>

      <button
        type="button"
        onClick={() => setZone((prev) => (prev === 'IST' ? 'UTC' : 'IST'))}
        className="border border-[var(--lcd-ink)] px-1.5 py-1 text-[10px] font-bold uppercase tracking-[0.08em] bg-[var(--lcd-ink)] text-[var(--lcd-bg)] cursor-pointer active:translate-y-[1px]"
        aria-label={`Switch clock timezone, currently ${zone}`}
      >
        {zone}
      </button>
    </div>
  );
}

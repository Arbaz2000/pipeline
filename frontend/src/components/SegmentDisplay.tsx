interface SegmentDisplayProps {
  value: string;
  mask: string;
  size?: 'sm' | 'md' | 'lg' | 'xl';
  alert?: boolean;
  label?: string;
}

const SIZE_CLASSES: Record<NonNullable<SegmentDisplayProps['size']>, string> = {
  sm: 'text-sm',
  md: 'text-lg',
  lg: 'text-2xl',
  xl: 'text-3xl',
};

export function padDigits(value: number, digits: number): string {
  const safe = Math.max(0, Math.floor(Number.isFinite(value) ? value : 0));
  const str = String(safe);
  if (str.length >= digits) return str.slice(-digits);
  return str.padStart(digits, '0');
}

export function SegmentDisplay({
  value,
  mask,
  size = 'lg',
  alert = false,
  label,
}: SegmentDisplayProps) {
  return (
    <span
      className={`seg-readout ${SIZE_CLASSES[size]}`}
      aria-label={label ? `${label}: ${value}` : undefined}
    >
      <span className="seg-ghost" aria-hidden="true">
        {mask}
      </span>
      <span className={`seg-value ${alert ? 'seg-value-alert' : ''}`}>
        {value}
      </span>
    </span>
  );
}

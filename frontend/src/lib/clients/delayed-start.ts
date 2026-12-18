const DAY_MS = 86_400_000;

// Eight decimal places in days keep the rounding error below half a millisecond.
export function delayedDaysFromExpiry(expiry: number): number {
  return expiry < 0 ? Number((-expiry / DAY_MS).toFixed(8)) : 0;
}

export function delayedExpiry(days: number, original?: number): number {
  if (original != null && original < 0 && days === delayedDaysFromExpiry(original)) return original;
  return days > 0 ? -Math.max(1, Math.round(days * DAY_MS)) : 0;
}

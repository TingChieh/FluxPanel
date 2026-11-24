import dayjs from 'dayjs';

import type { ClientAccountView } from '@/schemas/clientAccount';
import type {
  LiveSpeed,
  TrafficAccountLandingItem,
  TrafficLandingCell,
  TrafficPeriod,
} from '@/schemas/traffic';

export type LandingCellView =
  | { kind: 'unassigned' }
  | { kind: 'assigned'; cell: TrafficLandingCell };

// A tag missing from byLanding is as unassigned as an explicit assigned=false; neither may render as 0 B.
export function landingCellView(item: TrafficAccountLandingItem, tag: string): LandingCellView {
  const cell = item.byLanding[tag];
  if (!cell || !cell.assigned) return { kind: 'unassigned' };
  return { kind: 'assigned', cell };
}

export function childEmailsByAccount(
  accounts: readonly ClientAccountView[] | undefined,
): Map<number, string[]> {
  const out = new Map<number, string[]>();
  for (const acc of accounts ?? []) {
    out.set(
      acc.id,
      acc.children.map((child) => child.email),
    );
  }
  return out;
}

export interface LiveTrafficView {
  receivedLive: boolean;
  userSpeeds: Record<string, LiveSpeed>;
  onlineEmails: Set<string> | null;
}

export interface MergedLiveState {
  online: boolean;
  upSpeed: number;
  downSpeed: number;
}

// Without the child list the server snapshot is the only honest answer; summing zero emails would read as idle.
export function mergeLiveForEmails(
  emails: readonly string[] | undefined,
  fallback: MergedLiveState,
  live: LiveTrafficView,
): MergedLiveState {
  if (!emails) return fallback;
  let online = fallback.online;
  if (live.onlineEmails) {
    online = emails.some((email) => live.onlineEmails!.has(email));
  }
  if (!live.receivedLive) return { ...fallback, online };
  let upSpeed = 0;
  let downSpeed = 0;
  for (const email of emails) {
    const speed = live.userSpeeds[email];
    if (!speed) continue;
    upSpeed += speed.up;
    downSpeed += speed.down;
  }
  return { online, upSpeed, downSpeed };
}

export function shiftAnchor(anchor: string, period: TrafficPeriod, delta: number): string {
  const base = dayjs(anchor);
  if (!base.isValid()) return anchor;
  if (period === 'day') return base.add(delta, 'day').format('YYYY-MM-DD');
  if (period === 'week') return base.add(delta * 7, 'day').format('YYYY-MM-DD');
  return base.startOf('month').add(delta, 'month').format('YYYY-MM-DD');
}

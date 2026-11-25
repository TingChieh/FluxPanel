import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import { afterEach, describe, expect, it, vi } from 'vitest';

import { chooseSelectOption } from '@/test/test-utils';

import TrafficPage from '@/pages/traffic/TrafficPage';
import { ThemeProvider } from '@/hooks/useTheme';
import { HttpUtil, Msg } from '@/utils';
import type { ClientAccountView } from '@/schemas/clientAccount';
import type {
  TrafficAccountDetailResponse,
  TrafficAccountLandingItem,
  TrafficClientsPageResponse,
  TrafficLandingsResponse,
  TrafficOverviewResponse,
} from '@/schemas/traffic';

const wsListeners = vi.hoisted(() => new Map<string, Set<(...args: unknown[]) => void>>());

vi.mock('@/api/websocket', () => ({
  getSharedWebSocketClient: () => ({
    isConnected: true,
    connect: vi.fn(),
    on: (ev: string, fn: (...args: unknown[]) => void) => {
      const set = wsListeners.get(ev) ?? new Set();
      set.add(fn);
      wsListeners.set(ev, set);
    },
    off: (ev: string, fn: (...args: unknown[]) => void) => {
      wsListeners.get(ev)?.delete(fn);
    },
  }),
}));

vi.mock('@/layouts/AppSidebar', () => ({
  default: () => <nav data-testid="sidebar" />,
}));

const plottedData = vi.hoisted(() => [] as unknown[][]);

vi.mock('uplot', () => ({
  default: class {
    constructor(_opts: unknown, data: unknown[]) {
      plottedData.push(data);
    }
    static paths = { spline: () => undefined };
    static pxRatio = 1;
    setData() {}
    setSize() {}
    redraw() {}
    destroy() {}
  },
}));

const MB = 1024 * 1024;
const GB = 1024 * MB;

function overview(): TrafficOverviewResponse {
  return {
    period: 'day',
    anchor: '2026-11-20',
    today: '2026-11-20',
    timezone: 'UTC',
    rangeStart: '2026-11-20',
    rangeEnd: '2026-11-20',
    bucketUnit: 'hour',
    hourlyRetentionCutoff: '2026-08-22',
    summary: {
      totalUp: 0,
      totalDown: 0,
      total: 3 * GB,
      prevTotal: 0,
      changePct: null,
      activeClients: 0,
      totalClients: 0,
      topClientEmail: '',
      topClientTotal: 0,
      onlineNodes: 0,
      totalNodes: 0,
      topNodeId: 0,
      topNodeName: '',
      topNodeTotal: 0,
      liveUpSpeed: 0,
      liveDownSpeed: 0,
      hasHistory: true,
      hourlyExpired: false,
    },
    series: [],
    nodes: [],
  };
}

function rawClientsPage(): TrafficClientsPageResponse {
  return {
    total: 1,
    page: 1,
    pageSize: 25,
    periodTotal: GB,
    items: [
      {
        email: 'raw-only@x',
        up: 0,
        down: GB,
        total: GB,
        sharePct: 100,
        online: false,
        upSpeed: 0,
        downSpeed: 0,
        deleted: false,
        landings: [],
        nodes: [],
      },
    ],
  };
}

function account(id: number, name: string, emails: string[]): ClientAccountView {
  return {
    id,
    name,
    enable: true,
    totalGB: 0,
    expiryTime: 0,
    reset: 0,
    resetDay: 0,
    resetWeekday: 0,
    resetMax: 0,
    resetCount: 0,
    trafficReset: 'never',
    trafficResetDay: 1,
    limitIp: 0,
    group: '',
    subId: '',
    comment: '',
    createdAt: 0,
    updatedAt: 0,
    childCount: emails.length,
    up: 0,
    down: 0,
    trafficUsed: 0,
    children: emails.map((email, i) => ({
      clientId: id * 10 + i,
      email,
      landingTag: '',
      enable: true,
      inboundIds: [],
      up: 0,
      down: 0,
      total: 0,
    })),
  };
}

const cell = (total: number, sharePct: number, assigned = true) => ({
  up: 0,
  down: total,
  total,
  sharePct,
  assigned,
});

function landingItem(over: Partial<TrafficAccountLandingItem>): TrafficAccountLandingItem {
  return {
    accountId: 1,
    name: 'alice',
    enable: true,
    online: false,
    upSpeed: 0,
    downSpeed: 0,
    up: 0,
    down: 0,
    total: 0,
    sharePct: 0,
    byLanding: {},
    legacyUp: 0,
    legacyDown: 0,
    legacyTotal: 0,
    nodes: [],
    ...over,
  };
}

// alice: legacy 1 GB plus exact landing bytes; bob: exit-b missing from byLanding, exit-c assigned but idle.
function landingsPage(over: Partial<TrafficLandingsResponse> = {}): TrafficLandingsResponse {
  return {
    total: 2,
    page: 1,
    pageSize: 25,
    periodTotal: 4 * GB,
    hasUnattributedHistory: true,
    landings: [
      { tag: 'to-exit-a', label: 'exit-a', up: 0, down: 2 * GB, total: 2 * GB, sharePct: 50 },
      { tag: 'to-exit-b', label: 'exit-b', up: 0, down: GB, total: GB, sharePct: 25 },
      { tag: 'to-exit-c', label: 'exit-c', up: 0, down: 0, total: 0, sharePct: 0 },
    ],
    items: [
      landingItem({
        accountId: 1,
        name: 'alice',
        total: 3 * GB,
        down: 3 * GB,
        sharePct: 75,
        byLanding: {
          'to-exit-a': cell(GB, 33.33),
          'to-exit-b': cell(GB, 33.33),
          'to-exit-c': cell(0, 0, false),
        },
        legacyDown: GB,
        legacyTotal: GB,
      }),
      landingItem({
        accountId: 2,
        name: 'bob',
        total: GB,
        down: GB,
        sharePct: 25,
        byLanding: {
          'to-exit-a': cell(GB, 100),
          'to-exit-c': cell(0, 0),
        },
      }),
    ],
    ...over,
  };
}

function accountDetail(
  over: Partial<TrafficAccountDetailResponse> = {},
): TrafficAccountDetailResponse {
  return {
    accountId: 1,
    name: 'alice',
    enable: true,
    group: '',
    comment: '',
    online: false,
    upSpeed: 0,
    downSpeed: 0,
    period: 'day',
    anchor: '2026-11-20',
    rangeStart: '2026-11-20',
    rangeEnd: '2026-11-20',
    bucketUnit: 'hour',
    summary: { totalUp: 0, totalDown: 3 * GB, total: 3 * GB, prevTotal: 0, changePct: null },
    legacyUp: 0,
    legacyDown: GB,
    legacyTotal: GB,
    hasUnattributedHistory: true,
    series: [],
    landingSeries: [],
    landings: [
      {
        tag: 'to-exit-a',
        label: 'exit-a',
        up: 0,
        down: GB,
        total: GB,
        sharePct: 33.33,
        assigned: true,
        online: false,
        upSpeed: 0,
        downSpeed: 0,
      },
      {
        tag: 'to-exit-c',
        label: 'exit-c',
        up: 0,
        down: 0,
        total: 0,
        sharePct: 0,
        assigned: false,
        online: false,
        upSpeed: 0,
        downSpeed: 0,
      },
    ],
    nodes: [
      {
        nodeId: 7,
        nodeName: 'edge-7',
        status: 'online',
        up: 0,
        down: 3 * GB,
        total: 3 * GB,
        sharePct: 100,
        deleted: false,
      },
    ],
    children: [
      {
        clientId: 11,
        email: 'alice__exit-a',
        landingTag: 'to-exit-a',
        isLegacy: false,
        enable: true,
        online: false,
        inboundIds: [1],
        upSpeed: 0,
        downSpeed: 0,
        periodUp: 0,
        periodDown: GB,
        periodTotal: GB,
        quotaUp: 0,
        quotaDown: 0,
        quotaTotal: 0,
      },
      {
        clientId: 10,
        email: 'alice',
        landingTag: 'legacy',
        isLegacy: true,
        enable: true,
        online: false,
        inboundIds: [4],
        upSpeed: 0,
        downSpeed: 0,
        periodUp: 0,
        periodDown: GB,
        periodTotal: GB,
        quotaUp: 0,
        quotaDown: 0,
        quotaTotal: 0,
      },
    ],
    quota: {
      totalGB: 0,
      usedUp: 0,
      usedDown: 0,
      usedTotal: 0,
      remaining: 0,
      expiryTime: 0,
      expired: false,
      depleted: false,
      reset: 0,
      resetDay: 0,
      resetWeekday: 0,
      resetMax: 0,
      resetCount: 0,
      trafficReset: 'never',
      trafficResetDay: 1,
    },
    ...over,
  };
}

type Route = (url: string) => Msg<unknown> | Promise<Msg<unknown>> | undefined;

function mockApi(routes: Route) {
  const urls: string[] = [];
  vi.spyOn(HttpUtil, 'get').mockImplementation(async (url: string) => {
    urls.push(url);
    const hit = await routes(url);
    if (hit) return hit;
    if (url.startsWith('/panel/api/traffic/overview')) return new Msg(true, '', overview());
    if (url.startsWith('/panel/api/traffic/clients')) return new Msg(true, '', rawClientsPage());
    if (url.startsWith('/panel/api/traffic/landings')) return new Msg(true, '', landingsPage());
    if (url.startsWith('/panel/api/traffic/account/')) return new Msg(true, '', accountDetail());
    if (url.startsWith('/panel/api/traffic/client/'))
      return new Msg(true, '', {
        email: 'alice__exit-a',
        online: false,
        deleted: false,
        upSpeed: 0,
        downSpeed: 0,
        summary: { totalUp: 0, totalDown: 0, total: 0, prevTotal: 0, changePct: null },
        series: [],
        landings: [],
        nodes: [],
      });
    return new Msg(false, `unexpected ${url}`, null);
  });
  return urls;
}

const withAccounts: Route = (url) =>
  url === '/panel/api/accounts/list'
    ? new Msg(true, '', [
        account(1, 'alice', ['alice', 'alice__exit-a']),
        account(2, 'bob', ['bob__exit-a']),
      ])
    : undefined;

// The table also renders titles into an aria-hidden measure row; assert against the visible header.
function matrixHeader(): HTMLElement {
  const head = document.querySelector<HTMLElement>('.traffic-matrix-table thead.ant-table-thead');
  if (!head) throw new Error('matrix header not rendered');
  return head;
}

function renderPage() {
  const qc = new QueryClient({ defaultOptions: { queries: { retry: false } } });
  return render(
    <ThemeProvider>
      <QueryClientProvider client={qc}>
        <MemoryRouter initialEntries={['/traffic']}>
          <TrafficPage />
        </MemoryRouter>
      </QueryClientProvider>
    </ThemeProvider>,
  );
}

describe('Traffic page logical-user landing matrix', () => {
  afterEach(() => {
    vi.restoreAllMocks();
    wsListeners.clear();
    plottedData.length = 0;
  });

  it('keeps the raw page and never asks for landings when the panel has no logical accounts', async () => {
    const urls = mockApi((url) =>
      url === '/panel/api/accounts/list' ? new Msg(true, '', []) : undefined,
    );
    renderPage();

    await waitFor(() => expect(screen.getByTestId('traffic-client-row-raw-only@x')).toBeTruthy());
    expect(urls).toContain('/panel/api/accounts/list');
    expect(screen.queryByText('By logical user (landing split)')).toBeNull();
    expect(screen.queryByTestId('traffic-landing-matrix')).toBeNull();
    expect(urls.some((u) => u.startsWith('/panel/api/traffic/landings'))).toBe(false);
  });

  it('falls back to the raw page when the account list cannot be loaded', async () => {
    mockApi((url) =>
      url === '/panel/api/accounts/list' ? new Msg(false, 'accounts down', null) : undefined,
    );
    renderPage();

    await waitFor(() => expect(screen.getByTestId('traffic-client-row-raw-only@x')).toBeTruthy());
    expect(screen.queryByTestId('traffic-landing-matrix')).toBeNull();
    expect(screen.queryByText('accounts down')).toBeNull();
  });

  it('defaults to the matrix and switches to the raw view and back in one click', async () => {
    const urls = mockApi(withAccounts);
    renderPage();

    await waitFor(() => expect(screen.getByTestId('traffic-landing-matrix')).toBeTruthy());
    expect(
      urls.some(
        (u) =>
          u.startsWith('/panel/api/traffic/landings?') &&
          u.includes('period=day') &&
          u.includes('sort=traffic') &&
          u.includes('page=1') &&
          u.includes('pageSize=25'),
      ),
    ).toBe(true);
    expect(screen.queryByTestId('traffic-client-row-raw-only@x')).toBeNull();

    fireEvent.click(screen.getByText('By raw account'));
    await waitFor(() => expect(screen.getByTestId('traffic-client-row-raw-only@x')).toBeTruthy());
    expect(screen.queryByTestId('traffic-landing-matrix')).toBeNull();
    expect(urls.some((u) => u.startsWith('/panel/api/traffic/clients?'))).toBe(true);

    fireEvent.click(screen.getByText('By logical user (landing split)'));
    await waitFor(() => expect(screen.getByTestId('traffic-landing-matrix')).toBeTruthy());
  });

  it('renders landing columns in API order and separates unassigned (—) from assigned-idle (0 B)', async () => {
    mockApi(withAccounts);
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-landing-matrix')).toBeTruthy());

    const heads = within(matrixHeader())
      .getAllByTestId(/^traffic-landing-col-/)
      .map((el) => el.getAttribute('data-testid'));
    expect(heads).toEqual([
      'traffic-landing-col-to-exit-a',
      'traffic-landing-col-to-exit-b',
      'traffic-landing-col-to-exit-c',
    ]);

    const aliceC = screen.getByTestId('traffic-cell-1-to-exit-c');
    expect(aliceC.getAttribute('data-state')).toBe('unassigned');
    expect(aliceC.textContent).toBe('—');

    const bobB = screen.getByTestId('traffic-cell-2-to-exit-b');
    expect(bobB.getAttribute('data-state')).toBe('unassigned');
    expect(bobB.textContent).toBe('—');

    const bobC = screen.getByTestId('traffic-cell-2-to-exit-c');
    expect(bobC.getAttribute('data-state')).toBe('assigned');
    expect(bobC.textContent).toBe('0 B');
  });

  it('keeps pre-split history in its own column and never folds it into landing cells', async () => {
    mockApi(withAccounts);
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-landing-matrix')).toBeTruthy());

    expect(within(matrixHeader()).getByTestId('traffic-legacy-col')).toBeTruthy();
    expect(screen.getByTestId('traffic-legacy-1').textContent).toBe('1.00 GB');
    expect(screen.getByTestId('traffic-cell-1-to-exit-a').textContent).toBe('1.00 GB33.33%');
    expect(screen.getByTestId('traffic-cell-1-to-exit-b').textContent).toBe('1.00 GB33.33%');
    expect(screen.getByTestId('traffic-total-1').textContent).toContain('3.00 GB');
  });

  it('hides the history column when the window has no unattributed traffic', async () => {
    mockApi(
      (url) =>
        withAccounts(url) ??
        (url.startsWith('/panel/api/traffic/landings')
          ? new Msg(true, '', landingsPage({ hasUnattributedHistory: false }))
          : undefined),
    );
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-landing-matrix')).toBeTruthy());
    expect(screen.queryByTestId('traffic-legacy-col')).toBeNull();
    expect(screen.queryByTestId('traffic-legacy-1')).toBeNull();
  });

  it('shows the empty state when no logical user matches the filters', async () => {
    mockApi(
      (url) =>
        withAccounts(url) ??
        (url.startsWith('/panel/api/traffic/landings')
          ? new Msg(true, '', landingsPage({ total: 0, items: [] }))
          : undefined),
    );
    renderPage();
    await waitFor(() => expect(screen.getByText('No matching users')).toBeTruthy());
    expect(screen.queryByTestId('traffic-landing-matrix')).toBeNull();
  });

  it('surfaces a landings failure with a retry instead of an empty matrix', async () => {
    let attempts = 0;
    mockApi((url) => {
      const hit = withAccounts(url);
      if (hit) return hit;
      if (!url.startsWith('/panel/api/traffic/landings')) return undefined;
      attempts += 1;
      return attempts === 1
        ? new Msg(false, 'landings exploded', null)
        : new Msg(true, '', landingsPage());
    });
    renderPage();
    await waitFor(() => expect(screen.getByText('landings exploded')).toBeTruthy());
    expect(screen.queryByText('No matching users')).toBeNull();

    fireEvent.click(screen.getByTestId('traffic-landings-retry'));
    await waitFor(() => expect(screen.getByTestId('traffic-landing-matrix')).toBeTruthy());
    expect(attempts).toBe(2);
  });

  it('merges live WS speed and presence across every child email of a logical user', async () => {
    mockApi(withAccounts);
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-account-open-1')).toBeTruthy());

    act(() => {
      for (const fn of wsListeners.get('traffic') ?? []) {
        fn({
          liveTotalSpeed: { up: 3 * MB, down: 6 * MB },
          liveUserSpeeds: {
            alice: { up: MB, down: 2 * MB },
            'alice__exit-a': { up: 2 * MB, down: 4 * MB },
          },
          onlineClients: ['alice__exit-a'],
        });
      }
    });

    const aliceRow = screen.getByTestId('traffic-account-open-1');
    await waitFor(() => expect(aliceRow.textContent).toContain('↑ 3.00 MB/s / ↓ 6.00 MB/s'));
    expect(within(aliceRow).getByRole('img', { name: 'Online' })).toBeTruthy();
    const bobRow = screen.getByTestId('traffic-account-open-2');
    expect(bobRow.textContent).toContain('Idle');
    expect(within(bobRow).getByRole('img', { name: 'Offline' })).toBeTruthy();
  });

  it('drills from a matrix row into landings, entry nodes and child emails, then into a child', async () => {
    const urls = mockApi(withAccounts);
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-account-open-1')).toBeTruthy());

    fireEvent.click(screen.getByTestId('traffic-account-open-1'));
    await waitFor(() => expect(screen.getByTestId('traffic-account-landings')).toBeTruthy());
    expect(urls).toContain('/panel/api/traffic/account/1?period=day');

    const landings = screen.getByTestId('traffic-account-landings');
    expect(within(landings).getByTestId('traffic-account-landing-to-exit-a').textContent).toContain(
      '1.00 GB',
    );
    const unassigned = within(landings).getByTestId('traffic-account-landing-to-exit-c');
    expect(unassigned.textContent).toContain('Not assigned');
    expect(unassigned.textContent).not.toContain('0 B');
    expect(within(landings).getByTestId('traffic-account-legacy').textContent).toContain('1.00 GB');

    expect(within(screen.getByTestId('traffic-account-nodes')).getByText('edge-7')).toBeTruthy();
    const children = screen.getByTestId('traffic-account-children');
    expect(within(children).getByText('Legacy')).toBeTruthy();

    fireEvent.click(screen.getByTestId('traffic-account-child-alice__exit-a'));
    await waitFor(() =>
      expect(urls.some((u) => u.startsWith('/panel/api/traffic/client/alice__exit-a'))).toBe(true),
    );
  });

  it('switches drawer period and anchor and requests exactly that window', async () => {
    const urls = mockApi(
      (url) =>
        withAccounts(url) ??
        (url === '/panel/api/traffic/account/1?period=week'
          ? new Msg(
              true,
              '',
              accountDetail({
                period: 'week',
                anchor: '2026-11-20',
                rangeStart: '2026-11-16',
                rangeEnd: '2026-11-22',
              }),
            )
          : undefined),
    );
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-account-open-1')).toBeTruthy());
    fireEvent.click(screen.getByTestId('traffic-account-open-1'));
    await waitFor(() => expect(screen.getByTestId('traffic-account-range')).toBeTruthy());

    const drawer = screen.getByRole('dialog');
    fireEvent.click(within(drawer).getByText('Week'));
    await waitFor(() =>
      expect(screen.getByTestId('traffic-account-range').textContent).toBe(
        '2026-11-16 ~ 2026-11-22',
      ),
    );
    expect(urls).toContain('/panel/api/traffic/account/1?period=week');

    fireEvent.click(within(drawer).getByLabelText('Previous period'));
    await waitFor(() =>
      expect(urls).toContain('/panel/api/traffic/account/1?period=week&anchor=2026-11-13'),
    );
  });

  it('opens a child in the window chosen inside the account drawer, not the page window', async () => {
    const urls = mockApi(
      (url) =>
        withAccounts(url) ??
        (url.startsWith('/panel/api/traffic/account/1?period=week')
          ? new Msg(
              true,
              '',
              accountDetail({
                period: 'week',
                rangeStart: '2026-11-09',
                rangeEnd: '2026-11-15',
              }),
            )
          : undefined),
    );
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-account-open-1')).toBeTruthy());
    fireEvent.click(screen.getByTestId('traffic-account-open-1'));
    await waitFor(() => expect(screen.getByTestId('traffic-account-range')).toBeTruthy());

    const drawer = screen.getByRole('dialog');
    fireEvent.click(within(drawer).getByText('Week'));
    fireEvent.click(within(drawer).getByLabelText('Previous period'));
    await waitFor(() =>
      expect(urls).toContain('/panel/api/traffic/account/1?period=week&anchor=2026-11-13'),
    );
    await waitFor(() =>
      expect(screen.getByTestId('traffic-account-range').textContent).toBe(
        '2026-11-09 ~ 2026-11-15',
      ),
    );

    fireEvent.click(screen.getByTestId('traffic-account-child-alice__exit-a'));
    await waitFor(() =>
      expect(urls.filter((u) => u.startsWith('/panel/api/traffic/client/'))).toEqual([
        '/panel/api/traffic/client/alice__exit-a?period=week&anchor=2026-11-13',
      ]),
    );
  });

  it('disables child drill-down while the drawer still shows the previous window, then drills in the new one', async () => {
    let releaseWeek: (() => void) | undefined;
    const urls = mockApi((url) => {
      const hit = withAccounts(url);
      if (hit) return hit;
      if (url === '/panel/api/traffic/account/1?period=week&anchor=2026-11-13') {
        return new Promise((resolve) => {
          releaseWeek = () =>
            resolve(
              new Msg(
                true,
                '',
                accountDetail({
                  period: 'week',
                  anchor: '2026-11-13',
                  rangeStart: '2026-11-09',
                  rangeEnd: '2026-11-15',
                }),
              ),
            );
        });
      }
      if (url === '/panel/api/traffic/account/1?period=week') {
        return new Promise(() => {});
      }
      return undefined;
    });
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-account-open-1')).toBeTruthy());
    fireEvent.click(screen.getByTestId('traffic-account-open-1'));
    await waitFor(() => expect(screen.getByTestId('traffic-account-range')).toBeTruthy());

    const drawer = screen.getByRole('dialog');
    fireEvent.click(within(drawer).getByText('Week'));
    fireEvent.click(within(drawer).getByLabelText('Previous period'));
    await waitFor(() => expect(releaseWeek).toBeDefined());

    expect(screen.getByTestId('traffic-account-range').textContent).toBe('2026-11-20');
    const staleChild = screen.getByTestId('traffic-account-child-alice__exit-a');
    expect((staleChild as HTMLButtonElement).disabled).toBe(true);
    fireEvent.click(staleChild);
    await new Promise((r) => setTimeout(r, 50));
    expect(urls.some((u) => u.startsWith('/panel/api/traffic/client/'))).toBe(false);

    releaseWeek!();
    await waitFor(() =>
      expect(screen.getByTestId('traffic-account-range').textContent).toBe(
        '2026-11-09 ~ 2026-11-15',
      ),
    );
    fireEvent.click(screen.getByTestId('traffic-account-child-alice__exit-a'));
    await waitFor(() =>
      expect(urls.filter((u) => u.startsWith('/panel/api/traffic/client/'))).toEqual([
        '/panel/api/traffic/client/alice__exit-a?period=week&anchor=2026-11-13',
      ]),
    );
  });

  it('keeps the series selector unambiguous for tags that look like the aggregate or legacy keys', async () => {
    const point = (down: number) => ({
      timestamp: 1763600000,
      label: '08:00',
      up: 0,
      down,
      total: down,
      future: false,
    });
    const series = (label: string, tag: string, down: number, isLegacy = false) => ({
      tag,
      label,
      isLegacy,
      series: [point(down)],
    });
    mockApi(
      (url) =>
        withAccounts(url) ??
        (url.startsWith('/panel/api/traffic/account/1')
          ? new Msg(
              true,
              '',
              accountDetail({
                series: [point(9 * GB)],
                landingSeries: [
                  series('__all__', '__all__', 0),
                  series('all', 'all', 4 * GB),
                  series('legacy:legacy', 'legacy:legacy', 3 * GB),
                  series('legacy', 'legacy', 2 * GB, true),
                ],
              }),
            )
          : undefined),
    );
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-account-open-1')).toBeTruthy());
    fireEvent.click(screen.getByTestId('traffic-account-open-1'));
    const selectRoot = () => screen.getByLabelText('Series').closest('.ant-select') as HTMLElement;
    const selectedLabel = () => selectRoot().querySelector('.ant-select-content')?.textContent;
    const lastDowns = () => (plottedData[plottedData.length - 1] as number[][])[1];

    await screen.findByLabelText('Series');
    expect(selectedLabel()).toBe('All traffic');
    expect(lastDowns()).toEqual([9 * GB]);

    const pick = async (label: string, down: number) => {
      chooseSelectOption(screen.getByLabelText('Series').id, label);
      await waitFor(() => expect(lastDowns()).toEqual([down]));
      expect(selectedLabel()).toBe(label);
      const selected = document.querySelectorAll(
        '.ant-select-dropdown .ant-select-item-option-selected',
      );
      expect(Array.from(selected).map((o) => o.textContent)).toEqual([label]);
    };
    await pick('__all__', 0);
    await pick('all', 4 * GB);
    await pick('legacy:legacy', 3 * GB);
    await pick('Unsplit / History', 2 * GB);
    await pick('All traffic', 9 * GB);
  });

  it('shows the newest window even when an older drawer request resolves last', async () => {
    let releaseDay: (() => void) | undefined;
    mockApi((url) => {
      const hit = withAccounts(url);
      if (hit) return hit;
      if (url === '/panel/api/traffic/account/1?period=day') {
        return new Promise((resolve) => {
          releaseDay = () =>
            resolve(
              new Msg(
                true,
                '',
                accountDetail({ summary: { ...accountDetail().summary, total: 9 * GB } }),
              ),
            );
        });
      }
      if (url === '/panel/api/traffic/account/1?period=month') {
        return new Msg(
          true,
          '',
          accountDetail({
            period: 'month',
            rangeStart: '2026-11-01',
            rangeEnd: '2026-11-30',
            summary: { ...accountDetail().summary, total: 5 * GB },
          }),
        );
      }
      return undefined;
    });
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-account-open-1')).toBeTruthy());
    fireEvent.click(screen.getByTestId('traffic-account-open-1'));
    await waitFor(() => expect(releaseDay).toBeDefined());

    fireEvent.click(within(screen.getByRole('dialog')).getByText('Month'));
    await waitFor(() =>
      expect(screen.getByTestId('traffic-account-total').textContent).toBe('5.00 GB'),
    );
    releaseDay!();
    await new Promise((r) => setTimeout(r, 50));
    expect(screen.getByTestId('traffic-account-total').textContent).toBe('5.00 GB');
    expect(screen.getByTestId('traffic-account-range').textContent).toBe('2026-11-01 ~ 2026-11-30');
  });

  it('shows a drawer error with a working retry', async () => {
    let attempts = 0;
    mockApi((url) => {
      const hit = withAccounts(url);
      if (hit) return hit;
      if (url.startsWith('/panel/api/traffic/account/1')) {
        attempts += 1;
        return attempts === 1
          ? new Msg(false, 'account detail failed', null)
          : new Msg(true, '', accountDetail());
      }
      return undefined;
    });
    renderPage();
    await waitFor(() => expect(screen.getByTestId('traffic-account-open-1')).toBeTruthy());
    fireEvent.click(screen.getByTestId('traffic-account-open-1'));

    await waitFor(() => expect(screen.getByText('account detail failed')).toBeTruthy());
    fireEvent.click(screen.getByText('Retry'));
    await waitFor(() => expect(screen.getByTestId('traffic-account-landings')).toBeTruthy());
    expect(attempts).toBe(2);
  });
});

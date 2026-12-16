import { fireEvent, render, screen, waitFor, within } from '@testing-library/react';
import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { MemoryRouter } from 'react-router';
import { afterEach, describe, expect, it, vi } from 'vitest';

import TrafficPage from '@/pages/traffic/TrafficPage';
import { ThemeProvider } from '@/hooks/useTheme';
import { HttpUtil, Msg } from '@/utils';
import type { LandingAliasConfig, TrafficOverviewResponse } from '@/schemas/traffic';

vi.mock('@/api/websocket', () => ({
  getSharedWebSocketClient: () => ({
    isConnected: false,
    connect: vi.fn(),
    on: vi.fn(),
    off: vi.fn(),
  }),
}));

vi.mock('@/layouts/AppSidebar', () => ({
  default: () => <nav data-testid="sidebar" />,
}));

vi.mock('uplot', () => ({
  default: class {
    static paths = { spline: () => undefined };
    static pxRatio = 1;
    setData() {}
    setSize() {}
    redraw() {}
    destroy() {}
  },
}));

const overview: TrafficOverviewResponse = {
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
    total: 0,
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

const stored: LandingAliasConfig = {
  aliases: [{ outboundTag: 'to-relay-exit-a', landingTag: 'to-exit-a', label: 'Exit A' }],
  knownTags: ['to-exit-a', 'to-exit-b', 'to-relay-exit-b'],
};

function mockTrafficApi(saveResult: Msg<unknown>) {
  const gets: string[] = [];
  vi.spyOn(HttpUtil, 'get').mockImplementation(async (url: string) => {
    gets.push(url);
    if (url.startsWith('/panel/api/traffic/overview')) return new Msg(true, '', overview);
    if (url.startsWith('/panel/api/traffic/clients')) {
      return new Msg(true, '', { total: 0, page: 1, pageSize: 25, periodTotal: 0, items: [] });
    }
    if (url === '/panel/api/traffic/landingAliases') return new Msg(true, '', stored);
    return new Msg(true, '', {});
  });
  const post = vi.spyOn(HttpUtil, 'post').mockResolvedValue(saveResult);
  const clientFetches = () => gets.filter((u) => u.startsWith('/panel/api/traffic/clients')).length;
  return { post, clientFetches };
}

async function openEditor() {
  render(
    <ThemeProvider>
      <QueryClientProvider
        client={new QueryClient({ defaultOptions: { queries: { retry: false } } })}
      >
        <MemoryRouter initialEntries={['/traffic']}>
          <TrafficPage />
        </MemoryRouter>
      </QueryClientProvider>
    </ThemeProvider>,
  );
  fireEvent.click(await screen.findByRole('button', { name: /Merge landings/ }));
  const dialog = await screen.findByRole('dialog');
  await waitFor(() =>
    expect(within(dialog).getByLabelText('Outbound tag 1')).toHaveProperty(
      'value',
      'to-relay-exit-a',
    ),
  );
  return dialog;
}

function addRow(dialog: HTMLElement, outboundTag: string, landingTag: string) {
  fireEvent.click(within(dialog).getByRole('button', { name: /Add mapping/ }));
  fireEvent.change(within(dialog).getByLabelText('Outbound tag 2'), {
    target: { value: outboundTag },
  });
  fireEvent.change(within(dialog).getByLabelText('Counts as landing 2'), {
    target: { value: landingTag },
  });
}

describe('Traffic landing alias editor', () => {
  afterEach(() => {
    vi.restoreAllMocks();
  });

  // A save must post the whole table and refetch the open traffic views, or merged
  // landings only show up after a manual reload.
  it('saves the whole table and refreshes the traffic views', async () => {
    const { post, clientFetches } = mockTrafficApi(new Msg(true, 'Landing mappings saved', []));
    const dialog = await openEditor();
    await waitFor(() => expect(clientFetches()).toBeGreaterThan(0));
    const fetchesBeforeSave = clientFetches();

    addRow(dialog, ' to-relay-exit-b ', 'to-exit-b');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Save' }));

    await waitFor(() => expect(post).toHaveBeenCalledTimes(1));
    expect(post).toHaveBeenCalledWith(
      '/panel/api/traffic/landingAliases',
      {
        aliases: [
          { outboundTag: 'to-relay-exit-a', landingTag: 'to-exit-a', label: 'Exit A' },
          { outboundTag: ' to-relay-exit-b ', landingTag: 'to-exit-b', label: '' },
        ],
      },
      { headers: { 'Content-Type': 'application/json' } },
    );
    await waitFor(() => expect(clientFetches()).toBeGreaterThan(fetchesBeforeSave));
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
  });

  // The server rejects chains, self maps and reserved tags; the editor must stay open
  // with the admin's rows so the named tag can be fixed instead of retyped.
  it('keeps the editor and its rows when the server rejects the table', async () => {
    const { post, clientFetches } = mockTrafficApi(
      new Msg(false, 'invalid landing alias: "to-relay-exit-b" is mapped to itself'),
    );
    const dialog = await openEditor();
    await waitFor(() => expect(clientFetches()).toBeGreaterThan(0));
    const fetchesBeforeSave = clientFetches();

    addRow(dialog, 'to-relay-exit-b', 'to-relay-exit-b');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Save' }));

    await waitFor(() => expect(post).toHaveBeenCalledTimes(1));
    expect(screen.getByRole('dialog')).toBe(dialog);
    expect(within(dialog).getByLabelText('Outbound tag 2')).toHaveProperty(
      'value',
      'to-relay-exit-b',
    );
    expect(clientFetches()).toBe(fetchesBeforeSave);
  });

  // An empty row is a typing slip, not a request: block it inline rather than send it.
  it('blocks a row without an outbound tag before posting', async () => {
    const { post } = mockTrafficApi(new Msg(true, '', []));
    const dialog = await openEditor();

    addRow(dialog, '', 'to-exit-b');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Save' }));

    expect(await within(dialog).findByText('Pick or type an outbound tag')).toBeTruthy();
    expect(post).not.toHaveBeenCalled();
  });
});

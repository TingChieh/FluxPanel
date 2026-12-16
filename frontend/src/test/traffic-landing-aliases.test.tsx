import { act, fireEvent, render, screen, waitFor, within } from '@testing-library/react';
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
  let aliasesReply: Msg<unknown> | Promise<Msg<unknown>> = new Msg(true, '', stored);
  vi.spyOn(HttpUtil, 'get').mockImplementation(async (url: string) => {
    gets.push(url);
    if (url.startsWith('/panel/api/traffic/overview')) return new Msg(true, '', overview);
    if (url.startsWith('/panel/api/traffic/clients')) {
      return new Msg(true, '', { total: 0, page: 1, pageSize: 25, periodTotal: 0, items: [] });
    }
    if (url === '/panel/api/traffic/landingAliases') return aliasesReply;
    return new Msg(true, '', {});
  });
  const post = vi.spyOn(HttpUtil, 'post').mockResolvedValue(saveResult);
  const clientFetches = () => gets.filter((u) => u.startsWith('/panel/api/traffic/clients')).length;
  const replyAliases = (reply: Msg<unknown> | Promise<Msg<unknown>>) => {
    aliasesReply = reply;
  };
  return { post, clientFetches, replyAliases };
}

function renderTrafficPage() {
  // Reads stay fresh for 30s, as in the app's client, so a reopened editor meets a warm cache.
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false, staleTime: 30_000 } },
  });
  render(
    <ThemeProvider>
      <QueryClientProvider client={queryClient}>
        <MemoryRouter initialEntries={['/traffic']}>
          <TrafficPage />
        </MemoryRouter>
      </QueryClientProvider>
    </ThemeProvider>,
  );
  return queryClient;
}

async function openEditor() {
  const queryClient = renderTrafficPage();
  fireEvent.click(await screen.findByRole('button', { name: /Merge landings/ }));
  const dialog = await screen.findByRole('dialog');
  await waitFor(() =>
    expect(within(dialog).getByLabelText('Outbound tag 1')).toHaveProperty(
      'value',
      'to-relay-exit-a',
    ),
  );
  const refetchAliases = () =>
    act(() => queryClient.refetchQueries({ queryKey: ['traffic', 'landingAliases'] }));
  return { dialog, refetchAliases };
}

function draftEdits(dialog: HTMLElement) {
  fireEvent.change(within(dialog).getByLabelText('Display name 1'), {
    target: { value: 'draft' },
  });
  addRow(dialog, 'to-relay-exit-b', 'to-exit-b');
}

const draftTable = {
  aliases: [
    { outboundTag: 'to-relay-exit-a', landingTag: 'to-exit-a', label: 'draft' },
    { outboundTag: 'to-relay-exit-b', landingTag: 'to-exit-b', label: '' },
  ],
};

const saveButton = (dialog: HTMLElement) => within(dialog).getByRole('button', { name: /Save/ });

function deferred<T>() {
  let resolve!: (value: T) => void;
  const promise = new Promise<T>((r) => {
    resolve = r;
  });
  return { promise, resolve };
}

const optionTexts = () =>
  Array.from(document.querySelectorAll('.ant-select-item-option')).map((o) => o.textContent);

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
    const { dialog } = await openEditor();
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
    const { dialog } = await openEditor();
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
    const { dialog } = await openEditor();

    addRow(dialog, '', 'to-exit-b');
    fireEvent.click(within(dialog).getByRole('button', { name: 'Save' }));

    expect(await within(dialog).findByText('Pick or type an outbound tag')).toBeTruthy();
    expect(post).not.toHaveBeenCalled();
  });

  // The panel refetches on focus; a refresh that only brings new suggestions must not
  // throw away rows the admin is still typing.
  it('keeps unsaved edits when a refetch only brings new suggestions', async () => {
    const { post, replyAliases } = mockTrafficApi(new Msg(true, '', []));
    const { dialog, refetchAliases } = await openEditor();
    draftEdits(dialog);

    replyAliases(new Msg(true, '', { ...stored, knownTags: [...stored.knownTags, 'to-new-exit'] }));
    await refetchAliases();

    expect(within(dialog).getByLabelText('Display name 1')).toHaveProperty('value', 'draft');
    expect(within(dialog).getByLabelText('Outbound tag 2')).toHaveProperty(
      'value',
      'to-relay-exit-b',
    );
    const landing2 = within(dialog).getByLabelText('Counts as landing 2');
    fireEvent.focus(landing2);
    fireEvent.change(landing2, { target: { value: 'new' } });
    await waitFor(() => expect(optionTexts()).toContain('to-new-exit'));
    fireEvent.change(within(dialog).getByLabelText('Counts as landing 2'), {
      target: { value: 'to-exit-b' },
    });
    expect(within(dialog).getByLabelText('Display name 1')).toHaveProperty('value', 'draft');
    fireEvent.click(saveButton(dialog));
    await waitFor(() => expect(post).toHaveBeenCalledTimes(1));
    expect(post.mock.calls[0][1]).toEqual(draftTable);
  });

  // A table saved elsewhere while this editor was open must not be overwritten unseen:
  // the save stops and asks, and only an explicit choice lets the draft replace it.
  it('asks before overwriting mappings that changed on the server', async () => {
    const { post, replyAliases } = mockTrafficApi(new Msg(true, '', []));
    const { dialog } = await openEditor();
    draftEdits(dialog);
    replyAliases(new Msg(true, '', { ...stored, aliases: [] }));

    fireEvent.click(saveButton(dialog));

    expect(
      await within(dialog).findByText(/stored mappings changed after this editor opened/),
    ).toBeTruthy();
    expect(post).not.toHaveBeenCalled();
    await waitFor(() => expect(saveButton(dialog)).toHaveProperty('disabled', true));
    expect(within(dialog).getByLabelText('Display name 1')).toHaveProperty('value', 'draft');

    fireEvent.click(within(dialog).getByRole('button', { name: 'Keep my edits' }));
    fireEvent.click(saveButton(dialog));
    await waitFor(() => expect(post).toHaveBeenCalledTimes(1));
    expect(post.mock.calls[0][1]).toEqual(draftTable);
  });

  it('loads the changed server table when the admin chooses it', async () => {
    const { post, replyAliases } = mockTrafficApi(new Msg(true, '', []));
    const { dialog, refetchAliases } = await openEditor();
    draftEdits(dialog);
    const changed = { outboundTag: 'to-relay-exit-c', landingTag: 'to-exit-c', label: '' };
    replyAliases(new Msg(true, '', { ...stored, aliases: [changed] }));
    await refetchAliases();

    expect(within(dialog).getByLabelText('Display name 1')).toHaveProperty('value', 'draft');
    fireEvent.click(await within(dialog).findByRole('button', { name: 'Load stored mappings' }));

    expect(within(dialog).getByLabelText('Outbound tag 1')).toHaveProperty(
      'value',
      'to-relay-exit-c',
    );
    expect(within(dialog).queryByLabelText('Outbound tag 2')).toBeNull();
    fireEvent.click(saveButton(dialog));
    await waitFor(() => expect(post).toHaveBeenCalledTimes(1));
    expect(post.mock.calls[0][1]).toEqual({ aliases: [changed] });
  });

  // Save reads the stored table, then posts the form as it was when clicked; anything typed,
  // added or removed in between would be dropped, so the editor must lock until it settles.
  it('locks the editor while a save is in flight and posts the table as clicked', async () => {
    const { post, replyAliases } = mockTrafficApi(new Msg(true, '', []));
    const { dialog } = await openEditor();
    draftEdits(dialog);
    const preSaveRead = deferred<Msg<unknown>>();
    replyAliases(preSaveRead.promise);
    const write = deferred<Msg<unknown>>();
    post.mockReturnValueOnce(write.promise);

    const tryToEdit = async () => {
      await waitFor(() =>
        expect(within(dialog).getByLabelText('Display name 1')).toHaveProperty('disabled', true),
      );
      for (const field of ['Outbound tag', 'Counts as landing', 'Display name']) {
        for (const row of [1, 2]) {
          expect(within(dialog).getByLabelText(`${field} ${row}`)).toHaveProperty('disabled', true);
        }
      }
      fireEvent.click(within(dialog).getByRole('button', { name: /Add mapping/ }));
      fireEvent.click(within(dialog).getByRole('button', { name: 'Remove 1' }));
      expect(within(dialog).getByLabelText('Display name 1')).toHaveProperty('value', 'draft');
      expect(within(dialog).getByLabelText('Outbound tag 2')).toHaveProperty(
        'value',
        'to-relay-exit-b',
      );
      expect(within(dialog).queryByLabelText('Outbound tag 3')).toBeNull();
    };

    fireEvent.click(saveButton(dialog));
    await tryToEdit();
    expect(post).not.toHaveBeenCalled();

    preSaveRead.resolve(new Msg(true, '', stored));
    await waitFor(() => expect(post).toHaveBeenCalledTimes(1));
    await tryToEdit();

    write.resolve(new Msg(true, 'Landing mappings saved', []));
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());
    expect(post).toHaveBeenCalledTimes(1);
    expect(post.mock.calls[0][1]).toEqual(draftTable);
  });

  it('reads the stored table again each time the editor opens', async () => {
    const { replyAliases } = mockTrafficApi(new Msg(true, '', []));
    const { dialog } = await openEditor();
    fireEvent.click(within(dialog).getByRole('button', { name: 'Cancel' }));
    await waitFor(() => expect(screen.queryByRole('dialog')).toBeNull());

    const changed = { outboundTag: 'to-relay-exit-c', landingTag: 'to-exit-c', label: '' };
    replyAliases(new Msg(true, '', { ...stored, aliases: [changed] }));
    fireEvent.click(screen.getByRole('button', { name: /Merge landings/ }));
    const reopened = await screen.findByRole('dialog');
    await waitFor(() =>
      expect(within(reopened).getByLabelText('Outbound tag 1')).toHaveProperty(
        'value',
        'to-relay-exit-c',
      ),
    );
    expect(within(reopened).queryByLabelText('Outbound tag 2')).toBeNull();
  });

  // Without the stored table there is nothing to edit against: say so and offer a retry
  // instead of spinning, and never let a stale copy be saved over the real table.
  it('shows a retryable error when the table cannot be loaded', async () => {
    const { post, replyAliases } = mockTrafficApi(new Msg(true, '', []));
    replyAliases(new Msg(false, 'boom'));
    renderTrafficPage();
    fireEvent.click(await screen.findByRole('button', { name: /Merge landings/ }));
    const dialog = await screen.findByRole('dialog');

    expect(await within(dialog).findByText('Failed to load landing mappings')).toBeTruthy();
    await waitFor(() => expect(saveButton(dialog)).toHaveProperty('disabled', true));

    replyAliases(new Msg(true, '', stored));
    fireEvent.click(within(dialog).getByRole('button', { name: 'Retry' }));
    await waitFor(() =>
      expect(within(dialog).getByLabelText('Outbound tag 1')).toHaveProperty(
        'value',
        'to-relay-exit-a',
      ),
    );
    expect(saveButton(dialog)).toHaveProperty('disabled', false);
    expect(post).not.toHaveBeenCalled();
  });

  it('blocks saving while a refresh of the stored table is failing', async () => {
    const { post, replyAliases } = mockTrafficApi(new Msg(true, '', []));
    const { dialog, refetchAliases } = await openEditor();
    draftEdits(dialog);
    replyAliases(new Msg(false, 'boom'));
    await refetchAliases();

    expect(await within(dialog).findByText('Failed to load landing mappings')).toBeTruthy();
    await waitFor(() => expect(saveButton(dialog)).toHaveProperty('disabled', true));
    expect(within(dialog).getByLabelText('Display name 1')).toHaveProperty('value', 'draft');
    fireEvent.click(saveButton(dialog));
    expect(post).not.toHaveBeenCalled();
  });
});

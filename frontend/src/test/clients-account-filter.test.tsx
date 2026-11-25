import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { afterEach, describe, expect, it, vi } from 'vitest';

import ClientsPage from '@/pages/clients/ClientsPage';
import FilterDrawer from '@/pages/clients/FilterDrawer';
import { emptyFilters, type ClientFilters } from '@/pages/clients/filters';
import { chooseSelectOption, renderWithProviders } from '@/test/test-utils';
import { HttpUtil, Msg } from '@/utils';
import type { ClientAccountView } from '@/schemas/clientAccount';

vi.mock('@/layouts/AppSidebar', () => ({
  default: () => <nav data-testid="sidebar" />,
}));

vi.mock('@/api/websocket', () => ({
  getSharedWebSocketClient: () => ({
    isConnected: true,
    connect: vi.fn(),
    on: vi.fn(),
    off: vi.fn(),
  }),
}));

afterEach(() => {
  vi.restoreAllMocks();
  localStorage.clear();
});

function account(id: number, name: string, children: [string, string][]): ClientAccountView {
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
    childCount: children.length,
    up: 0,
    down: 0,
    trafficUsed: 0,
    children: children.map(([email, landingTag], i) => ({
      clientId: id * 10 + i,
      email,
      landingTag,
      enable: true,
      inboundIds: [1],
      up: 0,
      down: 0,
      total: 0,
    })),
  };
}

const ACCOUNTS = [
  account(1, 'alice', [
    ['alice', 'legacy'],
    ['alice__exit-a', 'to-exit-a'],
  ]),
  account(2, 'bob', [['bob__exit-a', 'to-exit-a']]),
];

function slim(email: string) {
  return {
    email,
    subId: '',
    enable: true,
    totalGB: 0,
    expiryTime: 0,
    limitIp: 0,
    reset: 0,
    resetDay: 0,
    resetWeekday: 0,
    resetMax: 0,
    inboundIds: [1],
    createdAt: 0,
    updatedAt: 0,
  };
}

function page(emails: string[]) {
  return {
    items: emails.map(slim),
    total: 3,
    filtered: emails.length,
    page: 1,
    pageSize: 25,
    groups: [],
    summary: {
      total: 3,
      active: 3,
      onlineCount: 0,
      depletedCount: 0,
      expiringCount: 0,
      deactiveCount: 0,
      online: [],
      depleted: [],
      expiring: [],
      deactive: [],
    },
  };
}

function mockPanel(accounts: ClientAccountView[]) {
  const pagedUrls: string[] = [];
  vi.spyOn(HttpUtil, 'get').mockImplementation(async (url: string) => {
    if (url.includes('/clients/list/paged')) {
      pagedUrls.push(url);
      const params = new URLSearchParams(url.split('?')[1]);
      return new Msg(
        true,
        '',
        page(
          params.get('account') === '1'
            ? ['alice', 'alice__exit-a']
            : ['alice', 'alice__exit-a', 'plain@x'],
        ),
      );
    }
    if (url === '/panel/api/accounts/list') return new Msg(true, '', accounts);
    if (url.includes('/inbounds/options')) return new Msg(true, '', []);
    return new Msg(true, '', []);
  });
  vi.spyOn(HttpUtil, 'post').mockImplementation(async (url: string) => {
    if (url.includes('/setting/defaultSettings')) return new Msg(true, '', { pageSize: 25 });
    return new Msg(true, '', []);
  });
  return pagedUrls;
}

function renderClients() {
  return renderWithProviders(
    <MemoryRouter initialEntries={['/clients']}>
      <ClientsPage />
    </MemoryRouter>,
  );
}

describe('clients page logical-account association', () => {
  it('tags each bound row with its account and landing, and filters the server list by it', async () => {
    const pagedUrls = mockPanel(ACCOUNTS);
    renderClients();

    await waitFor(() => expect(screen.getAllByTestId('client-account-tag-1')).toHaveLength(2));
    const tags = screen.getAllByTestId('client-account-tag-1').map((el) => el.textContent);
    expect(tags).toEqual(['alice · Legacy', 'alice · to-exit-a']);
    const plainRow = screen.getByText('plain@x').closest('tr')!;
    expect(within(plainRow).queryByTestId(/^client-account-tag-/)).toBeNull();

    fireEvent.click(screen.getAllByTestId('client-account-tag-1')[1]);
    await waitFor(() => expect(pagedUrls.some((u) => u.includes('account=1'))).toBe(true));
    const chip = await screen.findByTestId('client-account-filter-chip');
    expect(chip.textContent).toContain('alice');
    await waitFor(() => expect(screen.queryByText('plain@x')).toBeNull());

    fireEvent.click(chip.querySelector('.ant-tag-close-icon')!);
    await waitFor(() => expect(screen.getByText('plain@x')).toBeTruthy());
    expect(screen.queryByTestId('client-account-filter-chip')).toBeNull();
  });

  it('adds no account tags when the panel has no logical accounts', async () => {
    const pagedUrls = mockPanel([]);
    renderClients();

    await waitFor(() => expect(screen.getByText('plain@x')).toBeTruthy());
    expect(screen.queryByTestId(/^client-account-tag-/)).toBeNull();
    expect(pagedUrls.every((u) => !u.includes('account='))).toBe(true);
  });
});

describe('client filter drawer logical-account field', () => {
  function renderDrawer(accounts: ClientAccountView[], filters: ClientFilters = emptyFilters()) {
    const onChange = vi.fn();
    renderWithProviders(
      <FilterDrawer
        open
        onOpenChange={() => {}}
        filters={filters}
        onChange={onChange}
        inbounds={[]}
        protocols={[]}
        groups={[]}
        nodes={[]}
        accounts={accounts}
      />,
    );
    return onChange;
  }

  it('offers every account plus the unbound bucket and emits the server filter value', () => {
    const onChange = renderDrawer(ACCOUNTS);
    const fieldId = screen.getByLabelText('Logical user').id;

    chooseSelectOption(fieldId, 'Not in a logical user');
    expect(onChange).toHaveBeenLastCalledWith({ ...emptyFilters(), account: 'none' });

    chooseSelectOption(fieldId, 'bob');
    expect(onChange).toHaveBeenLastCalledWith({ ...emptyFilters(), account: '2' });
  });

  it('hides the field on a panel without logical accounts', () => {
    renderDrawer([]);
    expect(screen.queryByLabelText('Logical user')).toBeNull();
  });
});

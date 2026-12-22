import { fireEvent, screen, waitFor, within } from '@testing-library/react';
import { MemoryRouter } from 'react-router';
import { afterEach, beforeAll, describe, expect, it, vi } from 'vitest';

import AuditPage from '@/pages/audit/AuditPage';
import { HttpUtil } from '@/utils';
import { renderWithProviders } from './test-utils';

interface SentRequest {
  url: string;
  contentType: string | null;
  body: string;
}

const jsonResponse = (obj: unknown) =>
  new Response(JSON.stringify({ success: true, msg: '', obj }), {
    status: 200,
    headers: { 'Content-Type': 'application/json' },
  });

const SOURCES = [
  { nodeId: 0, name: 'local', totalHits: 10, activeClients: 1, lastSyncAt: 0, syncError: '' },
  {
    nodeId: 3,
    name: 'hk-edge',
    totalHits: 5,
    activeClients: 1,
    lastSyncAt: 1763540000,
    syncError: '',
  },
];

const SSH_ALERT = {
  id: 7,
  createdAt: 1763540000,
  date: '2026-11-19',
  email: 'ops',
  alertType: 'high_risk_port',
  severity: 1,
  ruleName: 'port:ssh',
  target: 'box.example.net:22',
  srcIp: '198.51.100.1',
  hitCount: 3,
  detail: 'Matched rule port:ssh on box.example.net:22',
  acked: false,
};

function stubAuditBackend(
  sent: SentRequest[],
  summaryUrls: string[] = [],
  clients: Record<string, unknown>[] = [],
  options?: {
    firstConfigResponse?: Response;
    alerts?: Record<string, unknown>[];
    clientDetails?: Record<string, Record<string, unknown>>;
    detailUrls?: string[];
  },
) {
  let trusted: string[] = [];
  let firstConfig = options?.firstConfigResponse;
  const fetchMock = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = String(input);
    if (url.endsWith('/csrf-token')) return jsonResponse('test-csrf-token');
    if (init?.method === 'POST' && url.startsWith('/panel/api/audit/')) {
      sent.push({
        url,
        contentType: new Headers(init.headers).get('Content-Type'),
        body: String(init.body),
      });
      if (url === `/panel/api/audit/alerts/trust/${SSH_ALERT.id}`) trusted = ['box.example.net'];
      return jsonResponse(null);
    }
    if (url.startsWith('/panel/api/audit/config')) {
      if (firstConfig) {
        const response = firstConfig;
        firstConfig = undefined;
        return response;
      }
      return jsonResponse({
        enabled: true,
        retentionDays: 30,
        maxDailySubnets: 8,
        maxConcurrentSubnets: 3,
        minSharingHits: 5,
        minConcurrentWindows: 2,
        sensitiveDomains: [],
        sensitiveKeywords: [],
        ignoreNoiseDomains: [],
        trustedTargets: trusted,
        trustedClients: ['roamer'],
        adminTestClients: ['tester'],
      });
    }
    if (url.startsWith('/panel/api/audit/alerts')) {
      if (options?.alerts) return jsonResponse(options.alerts);
      return jsonResponse(trusted.length ? [] : [SSH_ALERT]);
    }
    if (url.startsWith('/panel/api/audit/client')) {
      options?.detailUrls?.push(url);
      if (options?.clientDetails) {
        const parsed = new URL(url, 'http://panel');
        const id =
          parsed.searchParams.get('identity') ??
          parsed.searchParams.get('email') ??
          decodeURIComponent(parsed.pathname.replace(/^\/panel\/api\/audit\/client\/?/, ''));
        if (options.clientDetails[id]) {
          return jsonResponse(options.clientDetails[id]);
        }
      }
      return jsonResponse([]);
    }
    if (url.startsWith('/panel/api/audit/telegram')) {
      return jsonResponse({ enabled: true, chatId: '4242', hasBotToken: true });
    }
    if (url.startsWith('/panel/api/audit/digest')) {
      return jsonResponse({
        enabled: true,
        sendAt: '09:00',
        lang: 'zh-CN',
        deliveryNodeId: 3,
        lastSentDate: '',
        lastAttemptAt: 0,
        lastError: '',
      });
    }
    if (url.startsWith('/panel/api/audit/summary')) {
      summaryUrls.push(url);
      const date = new URL(url, 'http://panel').searchParams.get('date') ?? '2026-11-19';
      return jsonResponse({ date, days: 1, clients, sources: SOURCES });
    }
    return jsonResponse([]);
  });
  vi.stubGlobal('fetch', fetchMock);
}

function renderAuditPage() {
  renderWithProviders(
    <MemoryRouter initialEntries={['/audit']}>
      <AuditPage />
    </MemoryRouter>,
  );
}

describe('AuditPage', () => {
  // setup.components.ts stubs HttpUtil globally; the real encoder is what this test pins.
  beforeAll(() => {
    vi.mocked(HttpUtil.get).mockRestore();
    vi.mocked(HttpUtil.post).mockRestore();
  });

  afterEach(() => {
    vi.unstubAllGlobals();
    vi.useRealTimers();
  });

  // The Go handler binds with ShouldBindJSON; HttpUtil form-encodes unless told otherwise.
  it('saves rules as the JSON envelope the audit config handler binds', async () => {
    const sent: SentRequest[] = [];
    stubAuditBackend(sent);

    renderAuditPage();
    fireEvent.click(await screen.findByRole('tab', { name: 'Audit Rules' }));
    fireEvent.change(await screen.findByLabelText('Daily Distinct Networks Threshold'), {
      target: { value: '0' },
    });
    fireEvent.change(await screen.findByLabelText('Min Hits per Network'), {
      target: { value: '10' },
    });
    fireEvent.change(await screen.findByLabelText('Sustained 10m Windows'), {
      target: { value: '3' },
    });
    fireEvent.change(
      await screen.findByLabelText('Sensitive / Restricted Domains (one per line)'),
      {
        target: { value: 'restricted.example\n  news.blocked.test  \n' },
      },
    );
    const testers = await screen.findByLabelText('Admin test clients (one per line)');
    expect((testers as HTMLTextAreaElement).value).toBe('tester');
    fireEvent.change(testers, { target: { value: 'tester\n other ' } });
    fireEvent.click(screen.getByRole('button', { name: /Save & Re-evaluate History/ }));

    await waitFor(() => expect(sent).toHaveLength(1));
    expect(sent[0].url).toBe('/panel/api/audit/config');
    expect(sent[0].contentType).toMatch(/^application\/json/);
    expect(JSON.parse(sent[0].body)).toEqual({
      config: {
        enabled: true,
        retentionDays: 30,
        maxDailySubnets: 0,
        maxConcurrentSubnets: 3,
        minSharingHits: 10,
        minConcurrentWindows: 3,
        sensitiveDomains: ['restricted.example', 'news.blocked.test'],
        sensitiveKeywords: [],
        ignoreNoiseDomains: [],
        trustedTargets: [],
        trustedClients: ['roamer'],
        adminTestClients: ['tester', 'other'],
      },
      reevaluate: true,
    });
  });

  it.each(['unavailable', 'incomplete'])(
    'protects rules when the config is %s and retries the load',
    async (failure) => {
      const sent: SentRequest[] = [];
      stubAuditBackend(sent, [], [], {
        firstConfigResponse:
          failure === 'unavailable'
            ? new Response(null, { status: 503 })
            : jsonResponse({ enabled: true }),
      });
      renderAuditPage();
      fireEvent.click(await screen.findByRole('tab', { name: 'Audit Rules' }));
      const save = await screen.findByRole('button', { name: 'Save Rules' });
      const rescore = screen.getByRole('button', { name: /Save & Re-evaluate History/ });
      expect(save.matches(':disabled')).toBe(true);
      expect(rescore.matches(':disabled')).toBe(true);
      fireEvent.click(save);
      fireEvent.click(rescore);
      expect(sent).toEqual([]);
      fireEvent.click(await screen.findByRole('button', { name: 'Retry loading rules' }));
      await screen.findByDisplayValue('tester');
      fireEvent.change(screen.getByLabelText('Min Hits per Network'), { target: { value: '10' } });
      fireEvent.click(save);
      await waitFor(() => expect(sent).toHaveLength(1));
      expect(JSON.parse(sent[0].body).config).toMatchObject({
        minSharingHits: 10,
        trustedClients: ['roamer'],
        adminTestClients: ['tester'],
      });
    },
  );

  // Audit days are bucketed in the panel's zone, which can be a calendar day behind the browser.
  it('takes "today" from the server and derives "yesterday" from it', async () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    vi.setSystemTime(new Date(2026, 10, 20, 1, 30));
    const summaryUrls: string[] = [];
    stubAuditBackend([], summaryUrls);

    renderAuditPage();
    await waitFor(() => expect(summaryUrls).toHaveLength(1));
    expect(new URL(summaryUrls[0], 'http://panel').searchParams.get('date')).toBeNull();

    fireEvent.click(await screen.findByText('Yesterday'));
    await waitFor(() => expect(summaryUrls).toHaveLength(2));
    expect(new URL(summaryUrls[1], 'http://panel').searchParams.get('date')).toBe('2026-11-18');
  });

  // The token is write-only: an untouched field must send "" so the server keeps
  // the stored token, and the body must be JSON for ShouldBindJSON.
  it('saves Telegram settings as JSON without resending the stored token', async () => {
    const sent: SentRequest[] = [];
    stubAuditBackend(sent);

    renderAuditPage();
    fireEvent.click(await screen.findByRole('tab', { name: 'Notifications' }));
    const chat = await screen.findByLabelText('Chat ID');
    await waitFor(() => expect((chat as HTMLInputElement).value).toBe('4242'));
    fireEvent.change(chat, { target: { value: '777' } });
    fireEvent.click(screen.getAllByRole('button', { name: /^Save$/ })[0]);

    await waitFor(() => expect(sent).toHaveLength(1));
    expect(sent[0].url).toBe('/panel/api/audit/telegram');
    expect(sent[0].contentType).toMatch(/^application\/json/);
    expect(JSON.parse(sent[0].body)).toEqual({ enabled: true, chatId: '777', botToken: '' });
  });

  it('narrows the overview to the selected source node', async () => {
    const summaryUrls: string[] = [];
    stubAuditBackend([], summaryUrls);

    renderAuditPage();
    const filter = await screen.findByRole('combobox', { name: 'Source' });
    await waitFor(() => expect(summaryUrls.length).toBeGreaterThan(0));
    expect(new URL(summaryUrls[0], 'http://panel').searchParams.get('nodeId')).toBeNull();

    fireEvent.mouseDown(filter.closest('.ant-select') ?? filter);
    const option = await waitFor(() => {
      const found = Array.from(document.querySelectorAll('.ant-select-item-option')).find(
        (item) => item.textContent === 'hk-edge',
      );
      if (!found) throw new Error('hk-edge option not rendered');
      return found;
    });
    const before = summaryUrls.length;
    fireEvent.click(option);

    await waitFor(() => expect(summaryUrls.length).toBeGreaterThan(before));
    expect(
      new URL(summaryUrls[summaryUrls.length - 1], 'http://panel').searchParams.get('nodeId'),
    ).toBe('3');
  });

  // A one-click trust must reach the handler as JSON and show up in the rules
  // the admin edits, or the next "Save rules" would silently drop it again.
  it('trusts a host from an alert row and reloads the trusted targets', async () => {
    const sent: SentRequest[] = [];
    stubAuditBackend(sent);

    renderAuditPage();
    fireEvent.click(await screen.findByRole('tab', { name: /Security Alerts/ }));
    fireEvent.click(await screen.findByRole('button', { name: /Trust/ }));
    fireEvent.click(await screen.findByText('Trust this host on any port'));

    await waitFor(() => expect(sent).toHaveLength(1));
    expect(sent[0].url).toBe('/panel/api/audit/alerts/trust/7');
    expect(sent[0].contentType).toMatch(/^application\/json/);
    expect(JSON.parse(sent[0].body)).toEqual({ scope: 'host' });

    fireEvent.click(screen.getByRole('tab', { name: 'Audit Rules' }));
    const trustedTargets = await screen.findByLabelText('Trusted targets (one per line)');
    await waitFor(() =>
      expect((trustedTargets as HTMLTextAreaElement).value).toBe('box.example.net'),
    );
  });

  // Overview badges and metric highlights must separate high-risk concurrent
  // sharing from daily-only warnings and never mislabel trusted clients.
  it('distinguishes concurrent sharing, daily multi-network warning, and normal rows', async () => {
    stubAuditBackend(
      [],
      [],
      [
        {
          email: 'trusted-roamer',
          totalHits: 120,
          uniqueRootDomains: 5,
          uniqueIps: 4,
          uniqueSubnets: 3,
          maxConcurrentSubnets: 3,
          sharingAlert: false,
          concurrentSharingAlert: false,
          dailySharingAlert: false,
          highRiskHits: 0,
          warnRiskHits: 0,
          unackedAlerts: 0,
          topDomains: ['github.com'],
          lastSeen: 1763540000,
          nodeIds: [0],
        },
        {
          email: 'daily-roamer',
          totalHits: 180,
          uniqueRootDomains: 7,
          uniqueIps: 9,
          uniqueSubnets: 8,
          maxConcurrentSubnets: 1,
          sharingAlert: true,
          concurrentSharingAlert: false,
          dailySharingAlert: true,
          highRiskHits: 0,
          warnRiskHits: 0,
          unackedAlerts: 1,
          topDomains: ['openai.com'],
          lastSeen: 1763540000,
          nodeIds: [0],
        },
        {
          email: 'real-sharer',
          totalHits: 240,
          uniqueRootDomains: 8,
          uniqueIps: 5,
          uniqueSubnets: 4,
          maxConcurrentSubnets: 3,
          sharingAlert: true,
          concurrentSharingAlert: true,
          dailySharingAlert: false,
          highRiskHits: 0,
          warnRiskHits: 0,
          unackedAlerts: 1,
          topDomains: ['youtube.com'],
          lastSeen: 1763540000,
          nodeIds: [0],
        },
      ],
    );

    renderAuditPage();
    const trustedRow = (await screen.findByText('trusted-roamer')).closest('tr');
    const dailyRow = (await screen.findByText('daily-roamer')).closest('tr');
    const sharerRow = (await screen.findByText('real-sharer')).closest('tr');

    expect(trustedRow?.textContent).toContain('Normal');
    expect(trustedRow?.textContent).not.toContain('Concurrent Sharing');
    expect(trustedRow?.textContent).not.toContain('Daily Multi-Network');
    expect(trustedRow?.querySelector('.ant-tag-red')).toBeNull();

    expect(dailyRow?.textContent).toContain('Daily Multi-Network');
    expect(dailyRow?.textContent).not.toContain('Concurrent Sharing');
    expect(dailyRow?.querySelector('.ant-tag-red')).toBeNull();
    expect(dailyRow?.querySelectorAll('.ant-tag-gold').length).toBeGreaterThanOrEqual(2);

    expect(sharerRow?.textContent).toContain('Concurrent Sharing');
    expect(sharerRow?.querySelector('.ant-tag-red')?.textContent).toBe('3');
  });

  // maxDailySubnets=1 is rejected rather than silently rewritten to 2.
  it('blocks saving when maxDailySubnets is set to 1 and shows validation help', async () => {
    const sent: SentRequest[] = [];
    stubAuditBackend(sent);

    renderAuditPage();
    fireEvent.click(await screen.findByRole('tab', { name: 'Audit Rules' }));
    fireEvent.change(await screen.findByLabelText('Daily Distinct Networks Threshold'), {
      target: { value: '1' },
    });

    const help = await screen.findByText('Enter 0 (disabled) or an integer between 2 and 100.');
    expect(help.textContent).toContain('between 2 and 100');
    const saveBtn = screen.getByRole('button', { name: /Save Rules/ }) as HTMLButtonElement;
    expect(saveBtn.disabled).toBe(true);
    fireEvent.click(saveBtn);
    expect(sent).toHaveLength(0);
  });

  it('keys colliding account and raw rows by stable identity and opens distinct details', async () => {
    const errorSpy = vi.spyOn(console, 'error').mockImplementation(() => {});
    const detailUrls: string[] = [];
    const makeDetail = (identity: string, rootDomain: string) => ({
      email: 'conflict-user',
      identity,
      date: '2026-11-19',
      days: 1,
      hideNoise: true,
      totalHits: 10,
      noiseHits: 0,
      uniqueSubnets: 1,
      maxConcurrentSubnets: 1,
      categories: [],
      domains: [
        {
          rootDomain,
          category: 'other',
          riskLevel: 0,
          ruleHit: '',
          hitCount: 10,
          firstSeen: 1763540000,
          lastSeen: 1763540000,
          subdomains: [],
        },
      ],
      sourceIps: [],
      alerts: [],
    });

    stubAuditBackend(
      [],
      [],
      [
        {
          email: 'conflict-user',
          identity: 'account/3',
          totalHits: 100,
          uniqueRootDomains: 2,
          uniqueIps: 1,
          uniqueSubnets: 1,
          maxConcurrentSubnets: 1,
          sharingAlert: false,
          concurrentSharingAlert: false,
          dailySharingAlert: false,
          highRiskHits: 0,
          warnRiskHits: 0,
          unackedAlerts: 1,
          topDomains: ['acct-only.example'],
          lastSeen: 1763540000,
          nodeIds: [0],
        },
        {
          email: 'conflict-user',
          identity: 'raw/conflict-user',
          totalHits: 40,
          uniqueRootDomains: 1,
          uniqueIps: 1,
          uniqueSubnets: 1,
          maxConcurrentSubnets: 1,
          sharingAlert: false,
          concurrentSharingAlert: false,
          dailySharingAlert: false,
          highRiskHits: 0,
          warnRiskHits: 0,
          unackedAlerts: 1,
          topDomains: ['raw-only.example'],
          lastSeen: 1763540000,
          nodeIds: [0],
        },
      ],
      {
        detailUrls,
        clientDetails: {
          'account/3': makeDetail('account/3', 'acct-detail.example'),
          'raw/conflict-user': makeDetail('raw/conflict-user', 'raw-detail.example'),
        },
        alerts: [
          {
            ...SSH_ALERT,
            id: 101,
            email: 'conflict-user',
            identity: 'account/3',
            target: 'acct-secret.example:443',
          },
          {
            ...SSH_ALERT,
            id: 102,
            email: 'conflict-user',
            identity: 'raw/conflict-user',
            target: 'raw-secret.example:443',
          },
        ],
      },
    );

    try {
      renderAuditPage();
      const inspectButtons = await screen.findAllByRole('button', { name: /Inspect/ });
      expect(inspectButtons).toHaveLength(2);
      const [acctClientRow, rawClientRow] = inspectButtons.map((btn) => btn.closest('tr'));
      expect(acctClientRow?.textContent).toContain('#3');
      expect(acctClientRow?.textContent).not.toContain('Unbound');
      expect(rawClientRow?.textContent).toContain('Unbound');
      expect(rawClientRow?.textContent).not.toContain('#3');
      expect(errorSpy.mock.calls.some((args) => String(args[0]).includes('same key'))).toBe(false);

      fireEvent.click(inspectButtons[1]);
      await screen.findByText('raw-detail.example');
      expect(screen.queryByText('acct-detail.example')).toBeNull();
      expect(
        new URL(detailUrls[detailUrls.length - 1], 'http://panel').searchParams.get('identity'),
      ).toBe('raw/conflict-user');
      const drawer = screen.getByRole('dialog');
      const drawerTitle = drawer.querySelector('.ant-drawer-title')?.textContent ?? '';
      expect(drawerTitle).toContain('conflict-user');
      expect(drawerTitle).not.toContain('raw/');

      fireEvent.click(inspectButtons[0]);
      await screen.findByText('acct-detail.example');
      expect(screen.queryByText('raw-detail.example')).toBeNull();
      expect(
        new URL(detailUrls[detailUrls.length - 1], 'http://panel').searchParams.get('identity'),
      ).toBe('account/3');

      fireEvent.click(screen.getByRole('tab', { name: /Security Alerts/ }));
      const alertClientBtns = await screen.findAllByRole('button', { name: 'conflict-user' });
      expect(alertClientBtns).toHaveLength(2);

      fireEvent.click(alertClientBtns[1]);
      await screen.findByText('raw-detail.example');
      expect(
        new URL(detailUrls[detailUrls.length - 1], 'http://panel').searchParams.get('identity'),
      ).toBe('raw/conflict-user');
    } finally {
      errorSpy.mockRestore();
    }
  });

  // Both rows show the same name, target and severity; only the identity hint tells
  // the admin which one Ack will acknowledge.
  it('labels same-named alert rows by stable identity and acks the clicked row', async () => {
    const sent: SentRequest[] = [];
    stubAuditBackend(sent, [], [], {
      alerts: [
        { ...SSH_ALERT, id: 101, email: 'conflict-user', identity: 'account/3' },
        { ...SSH_ALERT, id: 102, email: 'conflict-user', identity: 'raw/conflict-user' },
      ],
    });

    renderAuditPage();
    fireEvent.click(await screen.findByRole('tab', { name: /Security Alerts/ }));
    const clientBtns = await screen.findAllByRole('button', { name: 'conflict-user' });
    const [accountRow, rawRow] = clientBtns.map((btn) => btn.closest('tr'));
    expect(accountRow?.textContent).toContain('#3');
    expect(accountRow?.textContent).not.toContain('Unbound');
    expect(rawRow?.textContent).toContain('Unbound');
    expect(rawRow?.textContent).not.toContain('#3');

    const rawAck = Array.from(rawRow?.querySelectorAll('button') ?? []).find((btn) =>
      btn.textContent?.includes('Ack'),
    );
    if (!rawAck) throw new Error('raw row has no Ack button');
    fireEvent.click(rawAck);
    await waitFor(() => expect(sent).toHaveLength(1));
    expect(sent[0].url).toBe('/panel/api/audit/alerts/ack/102');

    const accountAck = Array.from(accountRow?.querySelectorAll('button') ?? []).find((btn) =>
      btn.textContent?.includes('Ack'),
    );
    if (!accountAck) throw new Error('account row has no Ack button');
    fireEvent.click(accountAck);
    await waitFor(() => expect(sent).toHaveLength(2));
    expect(sent[1].url).toBe('/panel/api/audit/alerts/ack/101');
  });

  it('falls back to email when legacy rows omit identity', async () => {
    const detailUrls: string[] = [];
    stubAuditBackend(
      [],
      [],
      [
        {
          email: 'legacy-user',
          totalHits: 12,
          uniqueRootDomains: 1,
          uniqueIps: 1,
          uniqueSubnets: 1,
          maxConcurrentSubnets: 1,
          sharingAlert: false,
          concurrentSharingAlert: false,
          dailySharingAlert: false,
          highRiskHits: 0,
          warnRiskHits: 0,
          unackedAlerts: 0,
          topDomains: ['github.com'],
          lastSeen: 1763540000,
          nodeIds: [0],
        },
      ],
      {
        detailUrls,
        clientDetails: {
          'legacy-user': {
            email: 'legacy-user',
            identity: '',
            date: '2026-11-19',
            days: 1,
            hideNoise: true,
            totalHits: 12,
            noiseHits: 0,
            uniqueSubnets: 1,
            maxConcurrentSubnets: 1,
            categories: [],
            domains: [
              {
                rootDomain: 'legacy-domain.example',
                category: 'other',
                riskLevel: 0,
                ruleHit: '',
                hitCount: 12,
                firstSeen: 1763540000,
                lastSeen: 1763540000,
                subdomains: [],
              },
            ],
            sourceIps: [],
            alerts: [],
          },
        },
      },
    );

    renderAuditPage();
    fireEvent.click(await screen.findByRole('button', { name: /Inspect/ }));
    await screen.findByText('legacy-domain.example');
    expect(
      new URL(detailUrls[detailUrls.length - 1], 'http://panel').searchParams.get('identity'),
    ).toBe('legacy-user');
  });

  it('labels source IPs the counts leave out and why', async () => {
    const ipRow = (srcIp: string, ownSource?: string) => ({
      srcIp,
      subnet: `${srcIp.split('.').slice(0, 3).join('.')}.0/24`,
      hitCount: 6,
      firstSeen: 1763540000,
      lastSeen: 1763540000,
      activeHours: 1 << 15,
      activeCount: 1,
      nodeId: 0,
      ...(ownSource ? { ownSource } : {}),
    });
    stubAuditBackend(
      [],
      [],
      [
        {
          email: 'alice',
          identity: 'raw/alice',
          totalHits: 18,
          uniqueRootDomains: 1,
          uniqueIps: 1,
          uniqueSubnets: 1,
          maxConcurrentSubnets: 1,
          sharingAlert: false,
          concurrentSharingAlert: false,
          dailySharingAlert: false,
          highRiskHits: 0,
          warnRiskHits: 0,
          unackedAlerts: 0,
          topDomains: ['github.com'],
          lastSeen: 1763540000,
          nodeIds: [0],
        },
      ],
      {
        clientDetails: {
          'raw/alice': {
            email: 'alice',
            identity: 'raw/alice',
            date: '2026-11-19',
            days: 1,
            hideNoise: true,
            totalHits: 18,
            noiseHits: 0,
            uniqueSubnets: 1,
            maxConcurrentSubnets: 1,
            categories: [],
            domains: [],
            sourceIps: [
              ipRow('198.51.100.1'),
              ipRow('203.0.113.50', 'fleet'),
              ipRow('203.0.113.9', 'adminTest'),
            ],
            alerts: [],
          },
        },
      },
    );

    renderAuditPage();
    fireEvent.click(await screen.findByRole('button', { name: /Inspect/ }));
    const rowOf = async (ip: string) => (await screen.findByText(ip)).closest('tr') as HTMLElement;
    expect(within(await rowOf('203.0.113.50')).queryByText('Own server')).not.toBeNull();
    expect(within(await rowOf('203.0.113.9')).queryByText('Admin test address')).not.toBeNull();
    const counted = await rowOf('198.51.100.1');
    expect(within(counted).queryByText('Own server')).toBeNull();
    expect(within(counted).queryByText('Admin test address')).toBeNull();
  });

  it('flags a global-mode client and marks which destinations are in China', async () => {
    const client = {
      email: 'roamer',
      identity: 'raw/roamer',
      totalHits: 30,
      uniqueRootDomains: 3,
      uniqueIps: 1,
      uniqueSubnets: 1,
      maxConcurrentSubnets: 1,
      sharingAlert: false,
      concurrentSharingAlert: false,
      dailySharingAlert: false,
      highRiskHits: 0,
      warnRiskHits: 0,
      unackedAlerts: 0,
      topDomains: [],
      lastSeen: 1763540000,
      nodeIds: [0],
      globalModeDates: ['2026-11-18', '2026-11-19'],
    };
    const domain = (rootDomain: string, hitCount: number, cnHits: number) => ({
      rootDomain,
      category: 'other',
      riskLevel: 0,
      ruleHit: '',
      hitCount,
      cnHits,
      firstSeen: 1763540000,
      lastSeen: 1763540000,
      subdomains: [],
    });
    stubAuditBackend(
      [],
      [],
      [client, { ...client, email: 'steady', identity: 'raw/steady', globalModeDates: [] }],
      {
        clientDetails: {
          'raw/roamer': {
            email: 'roamer',
            identity: 'raw/roamer',
            date: '2026-11-19',
            days: 1,
            hideNoise: true,
            totalHits: 30,
            noiseHits: 0,
            cnHits: 14,
            globalModeDates: ['2026-11-18', '2026-11-19'],
            uniqueSubnets: 1,
            maxConcurrentSubnets: 1,
            categories: [],
            domains: [
              domain('feishu.cn', 10, 10),
              domain('bing.com', 12, 4),
              domain('github.com', 8, 0),
            ],
            sourceIps: [],
            alerts: [],
          },
        },
      },
    );

    renderAuditPage();
    const rows = (await screen.findAllByRole('button', { name: /Inspect/ })).map(
      (button) => button.closest('tr') as HTMLElement,
    );
    expect(within(rows[0]).getByText('Possible global mode')).toBeTruthy();
    expect(within(rows[0]).queryByText('Normal')).toBeNull();
    expect(within(rows[1]).queryByText('Possible global mode')).toBeNull();
    expect(within(rows[1]).getByText('Normal')).toBeTruthy();

    fireEvent.click(within(rows[0]).getByRole('button', { name: /Inspect/ }));
    const drawer = await screen.findByRole('dialog');
    await within(drawer).findByText('Possible global mode: 2026-11-18, 2026-11-19');
    expect(within(drawer).getByText('China: 14')).toBeTruthy();
    const rowText = (name: string) => within(drawer).getByText(name).closest('tr')?.textContent;
    expect(rowText('feishu.cn')).toMatch(/^feishu\.cnChina/);
    expect(rowText('bing.com')).toMatch(/^bing\.comPartly China/);
    expect(rowText('github.com')).not.toContain('China');
  });
});

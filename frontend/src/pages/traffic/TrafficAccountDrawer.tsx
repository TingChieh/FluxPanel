import { useId, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import dayjs, { type Dayjs } from 'dayjs';
import {
  Alert,
  Button,
  DatePicker,
  Drawer,
  Empty,
  Progress,
  Segmented,
  Select,
  Space,
  Spin,
  Tag,
  Tooltip,
  Typography,
} from 'antd';
import { InfoCircleOutlined, LeftOutlined, RightOutlined, TeamOutlined } from '@ant-design/icons';

import { useTrafficAccountDetailQuery } from '@/api/queries/useTrafficQueries';
import TrafficTrendChart from '@/components/viz/TrafficTrendChart';
import { ClientSpeedTag, isActiveSpeed } from '@/components/clients/ClientSpeedTag';
import { SizeFormatter } from '@/utils';
import type {
  TrafficAccountDetailResponse,
  TrafficLandingSeries,
  TrafficPeriod,
  TrafficSeriesPoint,
} from '@/schemas/traffic';
import { mergeLiveForEmails, shiftAnchor, type LiveTrafficView } from './landingMatrix';

export interface TrafficAccountDrawerTarget {
  accountId: number;
  name: string;
}

export interface TrafficWindow {
  period: TrafficPeriod;
  anchor: string;
}

interface TrafficAccountDrawerProps {
  target: TrafficAccountDrawerTarget | null;
  period: TrafficPeriod;
  anchor: string;
  today: string;
  live: LiveTrafficView;
  onClose: () => void;
  onSelectClient: (email: string, window: TrafficWindow) => void;
}

// Typed keys keep any landing tag (even "all" or "legacy:legacy") distinct from the aggregate and legacy series.
type SeriesKey = 'all' | `landing:${string}` | `legacy:${string}`;

function seriesKeyOf(series: TrafficLandingSeries): SeriesKey {
  return series.isLegacy ? `legacy:${series.tag}` : `landing:${series.tag}`;
}

function formatDeltaBadge(changePct: number | null | undefined) {
  if (changePct == null) return <Tag>—</Tag>;
  const sign = changePct > 0 ? '+' : '';
  const color = changePct > 0 ? 'green' : changePct < 0 ? 'volcano' : 'default';
  return (
    <Tag color={color}>
      {sign}
      {changePct}%
    </Tag>
  );
}

export default function TrafficAccountDrawer({
  target,
  period,
  anchor,
  today,
  live,
  onClose,
  onSelectClient,
}: TrafficAccountDrawerProps) {
  const { t } = useTranslation();
  return (
    <Drawer
      open={target !== null}
      onClose={onClose}
      size="large"
      destroyOnHidden
      aria-label={t('pages.traffic.accountDetailTitle')}
      title={
        target ? (
          <span className="traffic-drawer-title">
            <TeamOutlined aria-hidden />
            <span data-testid="traffic-account-drawer-title">{target.name}</span>
          </span>
        ) : (
          t('pages.traffic.accountDetailTitle')
        )
      }
    >
      {target && (
        <AccountDrawerBody
          key={target.accountId}
          accountId={target.accountId}
          initialPeriod={period}
          initialAnchor={anchor}
          today={today}
          live={live}
          onSelectClient={onSelectClient}
        />
      )}
    </Drawer>
  );
}

interface AccountDrawerBodyProps {
  accountId: number;
  initialPeriod: TrafficPeriod;
  initialAnchor: string;
  today: string;
  live: LiveTrafficView;
  onSelectClient: (email: string, window: TrafficWindow) => void;
}

function AccountDrawerBody({
  accountId,
  initialPeriod,
  initialAnchor,
  today,
  live,
  onSelectClient,
}: AccountDrawerBodyProps) {
  const { t } = useTranslation();
  const [period, setPeriod] = useState<TrafficPeriod>(initialPeriod);
  const [anchor, setAnchor] = useState(initialAnchor);
  const query = useTrafficAccountDetailQuery(accountId, period, anchor);
  const data = query.data;

  const effectiveAnchor = anchor || data?.anchor || today || dayjs().format('YYYY-MM-DD');
  const isViewingCurrent = !today || !data ? !anchor : data.rangeEnd >= today;

  const pickerMode = period === 'month' ? 'month' : period === 'week' ? 'week' : 'date';

  const controls = (
    <div className="traffic-drawer-controls">
      <Segmented<TrafficPeriod>
        size="small"
        value={period}
        onChange={setPeriod}
        options={[
          { value: 'day', label: t('pages.traffic.periodDay') },
          { value: 'week', label: t('pages.traffic.periodWeek') },
          { value: 'month', label: t('pages.traffic.periodMonth') },
        ]}
      />
      <Space.Compact size="small">
        <Button
          icon={<LeftOutlined aria-hidden />}
          aria-label={t('pages.traffic.prevPeriod')}
          onClick={() => setAnchor(shiftAnchor(effectiveAnchor, period, -1))}
        />
        <DatePicker
          size="small"
          picker={pickerMode}
          value={effectiveAnchor ? dayjs(effectiveAnchor) : null}
          allowClear={false}
          aria-label={t('pages.traffic.trendTitle')}
          onChange={(val: Dayjs | null) => setAnchor(val ? val.format('YYYY-MM-DD') : '')}
        />
        <Button
          icon={<RightOutlined aria-hidden />}
          aria-label={t('pages.traffic.nextPeriod')}
          disabled={isViewingCurrent}
          onClick={() => setAnchor(shiftAnchor(effectiveAnchor, period, 1))}
        />
      </Space.Compact>
      {!isViewingCurrent && (
        <Button type="link" size="small" onClick={() => setAnchor('')}>
          {t('pages.traffic.backToCurrent')}
        </Button>
      )}
      {data && (
        <Typography.Text
          type="secondary"
          className="traffic-range-label"
          data-testid="traffic-account-range"
        >
          {data.rangeStart === data.rangeEnd
            ? data.rangeStart
            : `${data.rangeStart} ~ ${data.rangeEnd}`}
        </Typography.Text>
      )}
    </div>
  );

  if (query.isPending) {
    return (
      <div className="traffic-drawer-body">
        {controls}
        <div className="traffic-drawer-loading">
          <Spin />
        </div>
      </div>
    );
  }

  if (query.isError) {
    return (
      <div className="traffic-drawer-body">
        {controls}
        <Alert
          type="error"
          showIcon
          data-testid="traffic-account-error"
          title={query.error instanceof Error ? query.error.message : t('somethingWentWrong')}
          action={
            <Button size="small" onClick={() => void query.refetch()}>
              {t('pages.traffic.retry')}
            </Button>
          }
        />
      </div>
    );
  }

  if (!data) return null;

  return (
    <div className="traffic-drawer-busy" aria-busy={query.isPlaceholderData}>
      {query.isPlaceholderData && <Spin className="traffic-drawer-busy-spin" />}
      <div className="traffic-drawer-body">
        {controls}
        <AccountDetailSections
          data={data}
          live={live}
          drillDisabled={query.isPlaceholderData}
          onSelectClient={(email) => onSelectClient(email, { period, anchor })}
        />
      </div>
    </div>
  );
}

interface AccountDetailSectionsProps {
  data: TrafficAccountDetailResponse;
  live: LiveTrafficView;
  // True while the previous window is shown for a newly picked one, so a drill-down cannot mix the two.
  drillDisabled: boolean;
  onSelectClient: (email: string) => void;
}

function AccountDetailSections({
  data,
  live,
  drillDisabled,
  onSelectClient,
}: AccountDetailSectionsProps) {
  const { t } = useTranslation();
  const seriesSelectId = useId();
  const [seriesKey, setSeriesKey] = useState<SeriesKey>('all');

  const childEmails = useMemo(() => data.children.map((c) => c.email), [data.children]);
  const landingLabels = useMemo(
    () => new Map(data.landings.map((l) => [l.tag, l.label])),
    [data.landings],
  );
  const merged = mergeLiveForEmails(
    childEmails,
    { online: data.online, upSpeed: data.upSpeed, downSpeed: data.downSpeed },
    live,
  );
  const speed = { up: merged.upSpeed, down: merged.downSpeed };

  const showLegacy = data.hasUnattributedHistory || data.legacyTotal > 0;
  const seriesOptions: { value: SeriesKey; label: string }[] = [
    { value: 'all', label: t('pages.traffic.seriesAll') },
    ...data.landingSeries.map((s) => ({
      value: seriesKeyOf(s),
      label: s.isLegacy ? t('pages.traffic.legacyColumn') : s.label,
    })),
  ];
  const chosenSeries = data.landingSeries.find((s) => seriesKeyOf(s) === seriesKey);
  const chosen: SeriesKey = chosenSeries ? seriesKey : 'all';
  const chartSeries: TrafficSeriesPoint[] = chosenSeries ? chosenSeries.series : data.series;
  const legacySharePct =
    data.summary.total > 0 ? Math.round((data.legacyTotal / data.summary.total) * 10000) / 100 : 0;

  return (
    <>
      <div className="traffic-drawer-summary">
        <div className="traffic-drawer-metric">
          <Typography.Text type="secondary">{t('pages.traffic.total')}</Typography.Text>
          <div className="traffic-drawer-metric-main">
            <strong data-testid="traffic-account-total">
              {SizeFormatter.sizeFormat(data.summary.total)}
            </strong>
            {formatDeltaBadge(data.summary.changePct)}
          </div>
          <Typography.Text type="secondary" className="traffic-sub-line">
            ↑ {SizeFormatter.sizeFormat(data.summary.totalUp)} / ↓{' '}
            {SizeFormatter.sizeFormat(data.summary.totalDown)}
          </Typography.Text>
        </div>
        <div className="traffic-drawer-metric">
          <Typography.Text type="secondary">{t('pages.traffic.liveSpeedCard')}</Typography.Text>
          <div className="traffic-drawer-metric-main">
            <span
              className={`traffic-status-dot ${merged.online ? 'is-online' : 'is-offline'}`}
              role="img"
              aria-label={merged.online ? t('online') : t('offline')}
            />
            {isActiveSpeed(speed) ? (
              <ClientSpeedTag speed={speed} />
            ) : (
              <Typography.Text type="secondary">{t('pages.traffic.idle')}</Typography.Text>
            )}
          </div>
          {!data.enable && <Tag>{t('disabled')}</Tag>}
        </div>
      </div>

      <div className="traffic-drawer-section">
        <div className="traffic-drawer-section-head">
          <Typography.Title level={5} style={{ margin: 0 }}>
            {t('pages.traffic.trendTitle')}
          </Typography.Title>
          {seriesOptions.length > 1 && (
            <Select<SeriesKey>
              id={seriesSelectId}
              size="small"
              value={chosen}
              onChange={setSeriesKey}
              options={seriesOptions}
              aria-label={t('pages.traffic.seriesSelect')}
              data-testid="traffic-account-series"
              style={{ minWidth: 140 }}
            />
          )}
        </div>
        <TrafficTrendChart series={chartSeries} height={200} />
      </div>

      <div className="traffic-drawer-section" data-testid="traffic-account-landings">
        <Typography.Title level={5}>{t('pages.traffic.landingBreakdown')}</Typography.Title>
        {data.landings.length === 0 && !showLegacy ? (
          <Empty
            description={t('pages.traffic.noBreakdownData')}
            image={Empty.PRESENTED_IMAGE_SIMPLE}
          />
        ) : (
          <div className="traffic-rank-list">
            {data.landings.map((item) => (
              <div
                key={item.tag}
                className="traffic-rank-row is-static"
                data-testid={`traffic-account-landing-${item.tag}`}
              >
                <div className="traffic-rank-row-top">
                  <span className="traffic-rank-name">
                    {item.assigned && (
                      <span
                        className={`traffic-status-dot ${item.online ? 'is-online' : 'is-offline'}`}
                      />
                    )}
                    <span className="traffic-rank-label">{item.label}</span>
                    <Typography.Text type="secondary" className="traffic-rank-share">
                      {item.tag}
                    </Typography.Text>
                  </span>
                  <span className="traffic-rank-total">
                    {item.assigned ? (
                      <>
                        <strong>{SizeFormatter.sizeFormat(item.total)}</strong>
                        <span className="traffic-rank-share">{item.sharePct}%</span>
                      </>
                    ) : (
                      <Tooltip title={t('pages.traffic.landingUnassigned', { tag: item.tag })}>
                        <span className="traffic-matrix-unassigned" data-state="unassigned">
                          — {t('pages.traffic.unassigned')}
                        </span>
                      </Tooltip>
                    )}
                  </span>
                </div>
                {item.assigned && (
                  <>
                    <div className="traffic-rank-row-sub">
                      <span>
                        ↑ {SizeFormatter.sizeFormat(item.up)} / ↓{' '}
                        {SizeFormatter.sizeFormat(item.down)}
                      </span>
                    </div>
                    <Progress
                      percent={item.sharePct}
                      showInfo={false}
                      size="small"
                      aria-label={`${item.label} ${item.sharePct}%`}
                    />
                  </>
                )}
              </div>
            ))}
            {showLegacy && (
              <div className="traffic-rank-row is-static" data-testid="traffic-account-legacy">
                <div className="traffic-rank-row-top">
                  <span className="traffic-rank-name">
                    <span className="traffic-rank-label">{t('pages.traffic.legacyColumn')}</span>
                    <Tooltip title={t('pages.traffic.legacyHint')}>
                      <InfoCircleOutlined aria-label={t('pages.traffic.legacyHint')} />
                    </Tooltip>
                  </span>
                  <span className="traffic-rank-total">
                    <strong>{SizeFormatter.sizeFormat(data.legacyTotal)}</strong>
                    <span className="traffic-rank-share">{legacySharePct}%</span>
                  </span>
                </div>
                <div className="traffic-rank-row-sub">
                  <span>
                    ↑ {SizeFormatter.sizeFormat(data.legacyUp)} / ↓{' '}
                    {SizeFormatter.sizeFormat(data.legacyDown)}
                  </span>
                </div>
                <Typography.Text type="secondary" className="traffic-landing-legacy-hint">
                  {t('pages.traffic.legacyHint')}
                </Typography.Text>
              </div>
            )}
          </div>
        )}
      </div>

      <div className="traffic-drawer-section" data-testid="traffic-account-nodes">
        <Typography.Title level={5}>{t('pages.traffic.nodeBreakdown')}</Typography.Title>
        {data.nodes.length === 0 ? (
          <Empty
            description={t('pages.traffic.noBreakdownData')}
            image={Empty.PRESENTED_IMAGE_SIMPLE}
          />
        ) : (
          <div className="traffic-rank-list">
            {data.nodes.map((item) => (
              <div key={item.nodeId} className="traffic-rank-row is-static">
                <div className="traffic-rank-row-top">
                  <span className="traffic-rank-name">
                    <span className={`traffic-status-dot is-${item.status}`} />
                    <span className="traffic-rank-label">
                      {item.nodeId === 0 ? t('pages.traffic.localNode') : item.nodeName}
                    </span>
                    {item.deleted && <Tag>{t('pages.traffic.deleted')}</Tag>}
                  </span>
                  <span className="traffic-rank-total">
                    <strong>{SizeFormatter.sizeFormat(item.total)}</strong>
                    <span className="traffic-rank-share">{item.sharePct}%</span>
                  </span>
                </div>
                <div className="traffic-rank-row-sub">
                  <span>
                    ↑ {SizeFormatter.sizeFormat(item.up)} / ↓ {SizeFormatter.sizeFormat(item.down)}
                  </span>
                </div>
                <Progress
                  percent={item.sharePct}
                  showInfo={false}
                  size="small"
                  aria-label={`${item.nodeName} ${item.sharePct}%`}
                />
              </div>
            ))}
          </div>
        )}
      </div>

      <div className="traffic-drawer-section" data-testid="traffic-account-children">
        <Typography.Title level={5}>{t('pages.traffic.childAccounts')}</Typography.Title>
        {data.children.length === 0 ? (
          <Empty
            description={t('pages.traffic.noBreakdownData')}
            image={Empty.PRESENTED_IMAGE_SIMPLE}
          />
        ) : (
          <div className="traffic-rank-list">
            {data.children.map((child) => {
              const childLive = mergeLiveForEmails(
                [child.email],
                { online: child.online, upSpeed: child.upSpeed, downSpeed: child.downSpeed },
                live,
              );
              const childSpeed = { up: childLive.upSpeed, down: childLive.downSpeed };
              return (
                <button
                  key={child.clientId}
                  type="button"
                  className={`traffic-rank-row ${drillDisabled ? 'is-static' : 'is-clickable'}`}
                  data-testid={`traffic-account-child-${child.email}`}
                  disabled={drillDisabled}
                  onClick={() => onSelectClient(child.email)}
                >
                  <div className="traffic-rank-row-top">
                    <span className="traffic-rank-name">
                      <span
                        className={`traffic-status-dot ${childLive.online ? 'is-online' : 'is-offline'}`}
                      />
                      <span className="traffic-rank-label">{child.email}</span>
                    </span>
                    <span className="traffic-rank-total">
                      <strong>{SizeFormatter.sizeFormat(child.periodTotal)}</strong>
                    </span>
                  </div>
                  <div className="traffic-child-meta">
                    <Tag color={child.isLegacy ? 'default' : 'blue'} className="traffic-matrix-tag">
                      {child.isLegacy
                        ? t('pages.traffic.legacyTag')
                        : (landingLabels.get(child.landingTag) ?? child.landingTag)}
                    </Tag>
                    {!child.enable && <Tag className="traffic-matrix-tag">{t('disabled')}</Tag>}
                    {child.inboundIds.length > 0 && (
                      <span>
                        {t('pages.clients.attachedInbounds')}:{' '}
                        {child.inboundIds.map((id) => `#${id}`).join(' ')}
                      </span>
                    )}
                    {isActiveSpeed(childSpeed) && <ClientSpeedTag speed={childSpeed} />}
                  </div>
                </button>
              );
            })}
          </div>
        )}
      </div>
    </>
  );
}

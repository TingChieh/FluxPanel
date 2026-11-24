import { useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import { Progress, Table, Tag, Tooltip, Typography } from 'antd';
import type { TableColumnsType } from 'antd';
import { InfoCircleOutlined } from '@ant-design/icons';

import { ClientSpeedTag, isActiveSpeed } from '@/components/clients/ClientSpeedTag';
import { SizeFormatter } from '@/utils';
import type { TrafficAccountLandingItem, TrafficLandingColumn } from '@/schemas/traffic';
import { landingCellView } from './landingMatrix';
import './TrafficPage.css';

const MAX_VISIBLE_ENTRY_NODES = 3;

export interface LandingMatrixTableProps {
  landings: TrafficLandingColumn[];
  items: TrafficAccountLandingItem[];
  showLegacy: boolean;
  loading?: boolean;
  onOpenAccount: (item: TrafficAccountLandingItem) => void;
}

export default function LandingMatrixTable({
  landings,
  items,
  showLegacy,
  loading = false,
  onOpenAccount,
}: LandingMatrixTableProps) {
  const { t } = useTranslation();

  const columns = useMemo<TableColumnsType<TrafficAccountLandingItem>>(() => {
    const nodeLabel = (nodeId: number, nodeName: string) =>
      nodeId === 0 ? t('pages.traffic.localNode') : nodeName;

    const userColumn: TableColumnsType<TrafficAccountLandingItem>[number] = {
      key: 'user',
      title: t('pages.traffic.accountColumn'),
      fixed: 'start',
      render: (_, item) => {
        const speed = { up: item.upSpeed, down: item.downSpeed };
        return (
          <button
            type="button"
            className="traffic-matrix-user"
            data-testid={`traffic-account-open-${item.accountId}`}
            onClick={() => onOpenAccount(item)}
          >
            <span className="traffic-matrix-user-name">
              <span
                className={`traffic-status-dot ${item.online ? 'is-online' : 'is-offline'}`}
                aria-label={item.online ? t('online') : t('offline')}
                role="img"
              />
              <span className="traffic-matrix-user-label" title={item.name}>
                {item.name}
              </span>
              {!item.enable && <Tag className="traffic-matrix-tag">{t('disabled')}</Tag>}
            </span>
            <span className="traffic-matrix-user-speed">
              {isActiveSpeed(speed) ? (
                <ClientSpeedTag speed={speed} />
              ) : (
                <Typography.Text type="secondary" className="traffic-idle-text">
                  {t('pages.traffic.idle')}
                </Typography.Text>
              )}
            </span>
          </button>
        );
      },
    };

    const landingColumns: TableColumnsType<TrafficAccountLandingItem> = landings.map((col) => ({
      key: `landing:${col.tag}`,
      align: 'end',
      width: 120,
      title: (
        <Tooltip
          title={t('pages.traffic.landingColumnHint', {
            tag: col.tag,
            total: SizeFormatter.sizeFormat(col.total),
            share: col.sharePct,
          })}
        >
          <span className="traffic-matrix-head" data-testid={`traffic-landing-col-${col.tag}`}>
            {col.label}
          </span>
        </Tooltip>
      ),
      render: (_, item) => {
        const view = landingCellView(item, col.tag);
        if (view.kind === 'unassigned') {
          return (
            <Tooltip title={t('pages.traffic.landingUnassigned', { tag: col.tag })}>
              <span
                className="traffic-matrix-unassigned"
                data-testid={`traffic-cell-${item.accountId}-${col.tag}`}
                data-state="unassigned"
              >
                —
              </span>
            </Tooltip>
          );
        }
        const { cell } = view;
        return (
          <Tooltip
            title={
              <>
                <div>
                  {t('pages.traffic.landingCellHint', { tag: col.tag, share: cell.sharePct })}
                </div>
                <div>
                  ↑ {SizeFormatter.sizeFormat(cell.up)} / ↓ {SizeFormatter.sizeFormat(cell.down)}
                </div>
              </>
            }
          >
            <span
              className={`traffic-matrix-cell${cell.total === 0 ? ' is-zero' : ''}`}
              data-testid={`traffic-cell-${item.accountId}-${col.tag}`}
              data-state="assigned"
            >
              <span className="traffic-matrix-cell-value">
                {SizeFormatter.sizeFormat(cell.total)}
              </span>
              {cell.total > 0 && (
                <span className="traffic-matrix-cell-share">{cell.sharePct}%</span>
              )}
            </span>
          </Tooltip>
        );
      },
    }));

    const legacyColumns: TableColumnsType<TrafficAccountLandingItem> = showLegacy
      ? [
          {
            key: 'legacy',
            align: 'end',
            width: 130,
            title: (
              <Tooltip title={t('pages.traffic.legacyHint')}>
                <span className="traffic-matrix-head" data-testid="traffic-legacy-col">
                  {t('pages.traffic.legacyColumn')}{' '}
                  <InfoCircleOutlined aria-label={t('pages.traffic.legacyHint')} />
                </span>
              </Tooltip>
            ),
            render: (_, item) => (
              <span
                className={`traffic-matrix-cell is-legacy${item.legacyTotal === 0 ? ' is-zero' : ''}`}
                data-testid={`traffic-legacy-${item.accountId}`}
              >
                <span className="traffic-matrix-cell-value">
                  {SizeFormatter.sizeFormat(item.legacyTotal)}
                </span>
              </span>
            ),
          },
        ]
      : [];

    const totalColumn: TableColumnsType<TrafficAccountLandingItem>[number] = {
      key: 'total',
      title: t('pages.traffic.totalShare'),
      width: 150,
      render: (_, item) => (
        <div className="traffic-matrix-total" data-testid={`traffic-total-${item.accountId}`}>
          <div className="traffic-matrix-total-row">
            <strong>{SizeFormatter.sizeFormat(item.total)}</strong>
            <span className="traffic-matrix-cell-share">{item.sharePct}%</span>
          </div>
          <Progress
            percent={item.sharePct}
            showInfo={false}
            size="small"
            aria-label={`${t('pages.traffic.share')} ${item.sharePct}%`}
          />
        </div>
      ),
    };

    const nodesColumn: TableColumnsType<TrafficAccountLandingItem>[number] = {
      key: 'nodes',
      title: t('pages.traffic.entryNodes'),
      width: 260,
      render: (_, item) => {
        if (item.nodes.length === 0) {
          return <Typography.Text type="secondary">—</Typography.Text>;
        }
        const hidden = item.nodes.slice(MAX_VISIBLE_ENTRY_NODES);
        return (
          <div className="traffic-matrix-nodes" data-testid={`traffic-nodes-${item.accountId}`}>
            {item.nodes.slice(0, MAX_VISIBLE_ENTRY_NODES).map((node) => {
              const label = nodeLabel(node.nodeId, node.nodeName);
              return (
                <span
                  key={node.nodeId}
                  className="traffic-client-node-chip"
                  title={`${label}: ${SizeFormatter.sizeFormat(node.total)} (${node.sharePct}%)`}
                >
                  <span className={`traffic-status-dot is-${node.status}`} />
                  <span className="traffic-client-node-name">{label}</span>
                  <span className="traffic-client-node-share">{node.sharePct}%</span>
                </span>
              );
            })}
            {hidden.length > 0 && (
              <span
                className="traffic-client-node-chip traffic-client-node-more"
                title={hidden
                  .map(
                    (node) =>
                      `${nodeLabel(node.nodeId, node.nodeName)}: ${SizeFormatter.sizeFormat(node.total)} (${node.sharePct}%)`,
                  )
                  .join(', ')}
              >
                {t('pages.traffic.moreNodes', { count: hidden.length })}
              </span>
            )}
          </div>
        );
      },
    };

    return [userColumn, ...landingColumns, ...legacyColumns, totalColumn, nodesColumn];
  }, [landings, showLegacy, onOpenAccount, t]);

  return (
    <Table<TrafficAccountLandingItem>
      className="traffic-matrix-table"
      data-testid="traffic-landing-matrix"
      size="small"
      rowKey="accountId"
      columns={columns}
      dataSource={items}
      loading={loading}
      pagination={false}
      scroll={{ x: 'max-content' }}
      tableLayout="fixed"
    />
  );
}

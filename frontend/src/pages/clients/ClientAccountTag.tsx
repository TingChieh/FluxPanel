import { useTranslation } from 'react-i18next';
import { Tag, Tooltip } from 'antd';

import type { ClientAccountView } from '@/schemas/clientAccount';
import { activateOnKey } from '@/utils/a11y';

export interface ClientAccountBinding {
  accountId: number;
  accountName: string;
  landingTag: string;
}

// Same buckets as the server's landingTagBucketKey: blank and "legacy" both mean the unsplit email.
function isLegacyLandingTag(tag: string): boolean {
  const trimmed = tag.trim();
  return trimmed === '' || trimmed.toLowerCase() === 'legacy';
}

export function accountBindingsByEmail(
  accounts: readonly ClientAccountView[] | undefined,
): Map<string, ClientAccountBinding> {
  const out = new Map<string, ClientAccountBinding>();
  for (const acc of accounts ?? []) {
    for (const child of acc.children) {
      out.set(child.email, {
        accountId: acc.id,
        accountName: acc.name,
        landingTag: child.landingTag,
      });
    }
  }
  return out;
}

interface ClientAccountTagProps {
  binding: ClientAccountBinding;
  active: boolean;
  onFilter: (accountId: number) => void;
}

export function ClientAccountTag({ binding, active, onFilter }: ClientAccountTagProps) {
  const { t } = useTranslation();
  const landing = isLegacyLandingTag(binding.landingTag)
    ? t('pages.traffic.legacyTag')
    : binding.landingTag.trim();
  const filter = () => {
    if (!active) onFilter(binding.accountId);
  };
  return (
    <Tooltip title={t('pages.clients.accountBinding', { name: binding.accountName, landing })}>
      <Tag
        color="purple"
        className="client-account-tag"
        data-testid={`client-account-tag-${binding.accountId}`}
        style={{ margin: 0, cursor: 'pointer', opacity: active ? 0.6 : 1, maxWidth: '100%' }}
        role="button"
        tabIndex={0}
        onClick={(e) => {
          e.stopPropagation();
          filter();
        }}
        onKeyDown={activateOnKey(filter)}
      >
        <span className="client-account-tag-name">{binding.accountName}</span>
        {' · '}
        {landing}
      </Tag>
    </Tooltip>
  );
}

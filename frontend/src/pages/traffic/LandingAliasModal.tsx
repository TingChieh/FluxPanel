import { useLayoutEffect, useMemo, useState } from 'react';
import { useTranslation } from 'react-i18next';
import {
  Alert,
  AutoComplete,
  Button,
  Empty,
  Form,
  Input,
  Modal,
  Space,
  Spin,
  Typography,
} from 'antd';
import { DeleteOutlined, PlusOutlined } from '@ant-design/icons';
import { FormProvider, useFieldArray, useForm } from 'react-hook-form';

import { FormField, rhfZodValidate } from '@/components/form/rhf';
import { useLandingAliasesQuery, useSaveLandingAliases } from '@/api/queries/useLandingAliases';
import {
  LandingAliasRowSchema,
  type LandingAlias,
  type LandingAliasFormValues,
  type LandingAliasRow,
} from '@/schemas/traffic';
import './LandingAliasModal.css';

const EMPTY_ROW: LandingAliasRow = { outboundTag: '', landingTag: '', label: '' };

function matchesTag(input: string, option?: { value?: string }): boolean {
  return (option?.value ?? '').toLowerCase().includes(input.toLowerCase());
}

function toRows(aliases: LandingAlias[]): LandingAliasRow[] {
  return aliases.map((alias) => ({
    outboundTag: alias.outboundTag,
    landingTag: alias.landingTag,
    label: alias.label ?? '',
  }));
}

function sameRows(a: LandingAliasRow[], b: LandingAliasRow[]): boolean {
  return (
    a.length === b.length &&
    a.every(
      (row, i) =>
        row.outboundTag === b[i].outboundTag &&
        row.landingTag === b[i].landingTag &&
        row.label === b[i].label,
    )
  );
}

export interface LandingAliasModalProps {
  onClose: () => void;
}

// Mounted only while open, so every session starts from a fresh read of the stored table.
export default function LandingAliasModal({ onClose }: LandingAliasModalProps) {
  const { t } = useTranslation();
  const aliasesQuery = useLandingAliasesQuery();
  const save = useSaveLandingAliases();
  const methods = useForm<LandingAliasFormValues>({ defaultValues: { aliases: [] } });
  const { fields, append, remove } = useFieldArray({ control: methods.control, name: 'aliases' });
  const current =
    aliasesQuery.isFetchedAfterMount && aliasesQuery.isSuccess ? aliasesQuery.data : undefined;
  const storedRows = useMemo(() => (current ? toRows(current.aliases) : null), [current]);

  // The first current read fills the form; baseRows is the table a save may replace, moved
  // only by the admin's choice when the stored table changes under the editor.
  const [initialRows, setInitialRows] = useState<LandingAliasRow[] | null>(null);
  const [baseRows, setBaseRows] = useState<LandingAliasRow[] | null>(null);
  if (initialRows === null && storedRows !== null) {
    setInitialRows(storedRows);
    setBaseRows(storedRows);
  }
  useLayoutEffect(() => {
    if (initialRows !== null) methods.reset({ aliases: initialRows });
  }, [initialRows, methods]);

  // Save posts the form as it stood when clicked, so nothing may change until it settles.
  const saving = methods.formState.isSubmitting;
  const changedElsewhere =
    baseRows !== null && storedRows !== null && !sameRows(storedRows, baseRows);
  const canSave = baseRows !== null && storedRows !== null && !changedElsewhere;

  const tagOptions = useMemo(() => {
    const config = aliasesQuery.data;
    const tags = new Set(config?.knownTags ?? []);
    for (const alias of config?.aliases ?? []) {
      tags.add(alias.outboundTag);
      tags.add(alias.landingTag);
    }
    return [...tags].sort((a, b) => a.localeCompare(b)).map((tag) => ({ value: tag }));
  }, [aliasesQuery.data]);

  const loadStoredRows = () => {
    if (storedRows === null) return;
    methods.reset({ aliases: storedRows });
    setBaseRows(storedRows);
  };

  // A fresh read right before the save keeps a table changed elsewhere from being overwritten unseen.
  const onSubmit = async ({ aliases }: LandingAliasFormValues) => {
    const latest = await aliasesQuery.refetch();
    if (!latest.isSuccess || baseRows === null) return;
    if (!sameRows(toRows(latest.data.aliases), baseRows)) return;
    const msg = await save.mutateAsync(aliases);
    if (msg?.success) onClose();
  };

  const outboundTagLabel = t('pages.traffic.landingAliases.outboundTag');
  const landingTagLabel = t('pages.traffic.landingAliases.landingTag');
  const displayNameLabel = t('pages.traffic.landingAliases.label');

  return (
    <Modal
      open
      title={t('pages.traffic.landingAliases.title')}
      okText={t('save')}
      cancelText={t('cancel')}
      okButtonProps={{ disabled: !canSave }}
      confirmLoading={saving}
      mask={{ closable: false }}
      width={760}
      onOk={methods.handleSubmit(onSubmit)}
      onCancel={onClose}
    >
      <Alert
        type="info"
        showIcon
        className="landing-alias-hint"
        title={t('pages.traffic.landingAliases.hint')}
      />
      {aliasesQuery.isError && (
        <Alert
          type="error"
          showIcon
          className="landing-alias-hint"
          title={t('pages.traffic.landingAliases.loadFailed')}
          action={
            <Button
              size="small"
              loading={aliasesQuery.isFetching}
              disabled={saving}
              onClick={() => void aliasesQuery.refetch()}
            >
              {t('pages.traffic.retry')}
            </Button>
          }
        />
      )}
      {changedElsewhere && (
        <Alert
          type="warning"
          showIcon
          className="landing-alias-hint"
          title={t('pages.traffic.landingAliases.changedElsewhere')}
          action={
            <Space orientation="vertical" size={4}>
              <Button size="small" disabled={saving} onClick={loadStoredRows}>
                {t('pages.traffic.landingAliases.loadStored')}
              </Button>
              <Button size="small" disabled={saving} onClick={() => setBaseRows(storedRows)}>
                {t('pages.traffic.landingAliases.keepEdits')}
              </Button>
            </Space>
          }
        />
      )}
      {initialRows === null ? (
        !aliasesQuery.isError && (
          <div className="landing-alias-loading">
            <Spin />
          </div>
        )
      ) : (
        <FormProvider {...methods}>
          <Form layout="vertical" component="div" disabled={saving}>
            {fields.length === 0 ? (
              <Empty
                image={Empty.PRESENTED_IMAGE_SIMPLE}
                description={t('pages.traffic.landingAliases.empty')}
              />
            ) : (
              <>
                <div className="landing-alias-head" aria-hidden>
                  <Typography.Text type="secondary">{outboundTagLabel}</Typography.Text>
                  <Typography.Text type="secondary">{landingTagLabel}</Typography.Text>
                  <Typography.Text type="secondary">{displayNameLabel}</Typography.Text>
                </div>
                {fields.map((row, idx) => (
                  <div key={row.id} className="landing-alias-row">
                    <FormField
                      name={['aliases', idx, 'outboundTag']}
                      rules={{ validate: rhfZodValidate(LandingAliasRowSchema.shape.outboundTag) }}
                    >
                      <AutoComplete
                        aria-label={`${outboundTagLabel} ${idx + 1}`}
                        placeholder={outboundTagLabel}
                        options={tagOptions}
                        filterOption={matchesTag}
                      />
                    </FormField>
                    <FormField
                      name={['aliases', idx, 'landingTag']}
                      rules={{ validate: rhfZodValidate(LandingAliasRowSchema.shape.landingTag) }}
                    >
                      <AutoComplete
                        aria-label={`${landingTagLabel} ${idx + 1}`}
                        placeholder={landingTagLabel}
                        options={tagOptions}
                        filterOption={matchesTag}
                      />
                    </FormField>
                    <FormField name={['aliases', idx, 'label']}>
                      <Input
                        aria-label={`${displayNameLabel} ${idx + 1}`}
                        placeholder={t('pages.traffic.landingAliases.labelPlaceholder')}
                      />
                    </FormField>
                    <Button
                      className="landing-alias-remove"
                      aria-label={`${t('remove')} ${idx + 1}`}
                      icon={<DeleteOutlined aria-hidden />}
                      onClick={() => remove(idx)}
                    />
                  </div>
                ))}
              </>
            )}
            <Button
              className="landing-alias-add"
              icon={<PlusOutlined aria-hidden />}
              onClick={() => append({ ...EMPTY_ROW })}
            >
              {t('pages.traffic.landingAliases.add')}
            </Button>
          </Form>
        </FormProvider>
      )}
    </Modal>
  );
}

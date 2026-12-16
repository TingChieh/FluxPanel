import { useEffect, useMemo } from 'react';
import { useTranslation } from 'react-i18next';
import { Alert, AutoComplete, Button, Empty, Form, Input, Modal, Spin, Typography } from 'antd';
import { DeleteOutlined, PlusOutlined } from '@ant-design/icons';
import { FormProvider, useFieldArray, useForm } from 'react-hook-form';

import { FormField, rhfZodValidate } from '@/components/form/rhf';
import { useLandingAliasesQuery, useSaveLandingAliases } from '@/api/queries/useLandingAliases';
import {
  LandingAliasRowSchema,
  type LandingAliasFormValues,
  type LandingAliasRow,
} from '@/schemas/traffic';
import './LandingAliasModal.css';

const EMPTY_ROW: LandingAliasRow = { outboundTag: '', landingTag: '', label: '' };

function matchesTag(input: string, option?: { value?: string }): boolean {
  return (option?.value ?? '').toLowerCase().includes(input.toLowerCase());
}

export interface LandingAliasModalProps {
  onClose: () => void;
}

// Mounted only while open, so every session starts from the stored table.
export default function LandingAliasModal({ onClose }: LandingAliasModalProps) {
  const { t } = useTranslation();
  const aliasesQuery = useLandingAliasesQuery();
  const save = useSaveLandingAliases();
  const methods = useForm<LandingAliasFormValues>({ defaultValues: { aliases: [] } });
  const { fields, append, remove } = useFieldArray({ control: methods.control, name: 'aliases' });
  const config = aliasesQuery.data;

  useEffect(() => {
    if (!config) return;
    methods.reset({
      aliases: config.aliases.map((alias) => ({
        outboundTag: alias.outboundTag,
        landingTag: alias.landingTag,
        label: alias.label ?? '',
      })),
    });
  }, [config, methods]);

  const tagOptions = useMemo(() => {
    const tags = new Set(config?.knownTags ?? []);
    for (const alias of config?.aliases ?? []) {
      tags.add(alias.outboundTag);
      tags.add(alias.landingTag);
    }
    return [...tags].sort((a, b) => a.localeCompare(b)).map((tag) => ({ value: tag }));
  }, [config]);

  const onSubmit = async ({ aliases }: LandingAliasFormValues) => {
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
      okButtonProps={{ disabled: !config }}
      confirmLoading={save.isPending}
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
      {!config ? (
        <div className="landing-alias-loading">
          <Spin />
        </div>
      ) : (
        <FormProvider {...methods}>
          <Form layout="vertical" component="div">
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

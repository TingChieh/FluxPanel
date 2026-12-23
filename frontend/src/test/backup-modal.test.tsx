import { afterEach, describe, expect, it } from 'vitest';
import { screen } from '@testing-library/react';

import BackupModal from '@/pages/index/BackupModal';
import { renderWithProviders } from './test-utils';

describe('BackupModal database dialect UI', () => {
  afterEach(() => {
    delete window.X_UI_DB_TYPE;
  });

  it('shows the PostgreSQL note and migration download when running on PostgreSQL', () => {
    window.X_UI_DB_TYPE = 'postgres';
    renderWithProviders(<BackupModal open basePath="/" onClose={() => {}} onBusy={() => {}} />);

    expect(screen.getByText(/This panel runs on PostgreSQL/)).toBeTruthy();
    expect(screen.getByRole('button', { name: 'Download Migration' })).toBeTruthy();
    expect(screen.getByText(/PostgreSQL dump \(\.dump\)/)).toBeTruthy();
  });

  it('hides PostgreSQL-only controls on SQLite', () => {
    window.X_UI_DB_TYPE = 'sqlite';
    renderWithProviders(<BackupModal open basePath="/" onClose={() => {}} onBusy={() => {}} />);

    expect(screen.queryByText(/This panel runs on PostgreSQL/)).toBeNull();
    expect(screen.queryByRole('button', { name: 'Download Migration' })).toBeNull();
    expect(screen.getByText(/containing a backup of your current database/)).toBeTruthy();
  });
});

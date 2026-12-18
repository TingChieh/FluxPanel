import { describe, it, expect } from 'vitest';
import { buildScriptCommand } from './install';

describe('buildScriptCommand', () => {
  it('uses the master install.sh for the latest version', () => {
    expect(buildScriptCommand({ version: '' })).toBe(
      'bash <(curl -Ls https://raw.githubusercontent.com/TingChieh/FluxPanel/main/install.sh)',
    );
  });

  it('pins a specific version by passing the tag to master install.sh', () => {
    const cmd = buildScriptCommand({ version: 'v3.4.1' });
    expect(cmd).toBe(
      'bash <(curl -Ls https://raw.githubusercontent.com/TingChieh/FluxPanel/main/install.sh) v3.4.1',
    );
  });

  it('supports the rolling dev-latest build', () => {
    const cmd = buildScriptCommand({ version: 'dev-latest' });
    expect(cmd).toBe(
      'bash <(curl -Ls https://raw.githubusercontent.com/TingChieh/FluxPanel/main/install.sh) dev-latest',
    );
  });
});

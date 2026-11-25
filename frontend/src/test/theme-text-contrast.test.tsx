import { theme } from 'antd';
import { describe, expect, it } from 'vitest';

import { buildAntdThemeConfig } from '@/hooks/useTheme';
import { RATIO_EPSILON, contrast, over, parseColor } from './color-contrast';

const MODES = [
  ['light', false, false],
  ['dark', true, false],
  ['ultra-dark', true, true],
] as const;

describe.each(MODES)('%s theme text tokens', (_mode, isDark, isUltra) => {
  const token = theme.getDesignToken(buildAntdThemeConfig(isDark, isUltra));
  const surfaces = (['colorBgLayout', 'colorBgContainer', 'colorBgElevated'] as const).flatMap(
    (bg) => {
      const base = parseColor(token[bg]);
      return [
        [bg, base],
        [`${bg} + colorFillQuaternary`, over(token.colorFillQuaternary, base)],
        [`${bg} + colorFillTertiary`, over(token.colorFillTertiary, base)],
      ] as const;
    },
  );

  // Share %, node chips, +N and Typography secondary are normal-size text: WCAG AA 4.5:1.
  it.each(['colorTextTertiary', 'colorTextDescription'] as const)(
    '%s reaches 4.5:1 on every panel surface and hover/chip fill',
    (role) => {
      const failing = surfaces
        .map(([name, surface]) => [name, contrast(token[role], surface)] as const)
        .filter(([, ratio]) => ratio < 4.5 - RATIO_EPSILON);
      expect(failing).toEqual([]);
    },
  );

  it('keeps disabled < tertiary < secondary < primary text', () => {
    const surface = parseColor(token.colorBgContainer);
    const levels = [
      token.colorTextDisabled,
      token.colorTextTertiary,
      token.colorTextSecondary,
      token.colorText,
    ].map((color) => contrast(color, surface));
    expect(levels).toEqual([...levels].sort((a, b) => a - b));
    expect(new Set(levels).size).toBe(levels.length);
  });
});

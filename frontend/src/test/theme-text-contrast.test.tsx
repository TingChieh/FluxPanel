import { theme } from 'antd';
import { describe, expect, it } from 'vitest';

import { buildAntdThemeConfig } from '@/hooks/useTheme';

type Rgba = [number, number, number, number];

function parseColor(value: string): Rgba {
  const hex = /^#([0-9a-f]{3}|[0-9a-f]{6})$/i.exec(value);
  if (hex) {
    const digits = hex[1]!.length === 3 ? [...hex[1]!].map((c) => c + c).join('') : hex[1]!;
    return [0, 2, 4].map((i) => parseInt(digits.slice(i, i + 2), 16)).concat(1) as Rgba;
  }
  const rgba = /^rgba?\(([^)]+)\)$/.exec(value);
  if (!rgba) throw new Error(`unparsed color ${value}`);
  const [r, g, b, a = 1] = rgba[1]!.split(',').map(Number);
  return [r!, g!, b!, a];
}

function over(top: string, under: Rgba): Rgba {
  const [r, g, b, a] = parseColor(top);
  return [r * a + under[0] * (1 - a), g * a + under[1] * (1 - a), b * a + under[2] * (1 - a), 1];
}

function luminance([r, g, b]: Rgba): number {
  const lin = (c: number) => {
    const s = c / 255;
    return s <= 0.04045 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4;
  };
  return 0.2126 * lin(r) + 0.7152 * lin(g) + 0.0722 * lin(b);
}

function contrast(text: string, surface: Rgba): number {
  const fg = luminance(over(text, surface));
  const bg = luminance(surface);
  return (Math.max(fg, bg) + 0.05) / (Math.min(fg, bg) + 0.05);
}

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
        .map(
          ([name, surface]) => [name, Number(contrast(token[role], surface).toFixed(2))] as const,
        )
        .filter(([, ratio]) => ratio < 4.5);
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

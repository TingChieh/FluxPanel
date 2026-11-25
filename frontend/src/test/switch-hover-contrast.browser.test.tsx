import { cleanup, render } from '@testing-library/react';
import { ConfigProvider, Modal, Switch } from 'antd';
import { afterEach, describe, expect, it } from 'vitest';
import { userEvent } from 'vitest/browser';

import { buildAntdThemeConfig } from '@/hooks/useTheme';
import { RATIO_EPSILON, contrast, over, parseColor } from './color-contrast';
import type { Rgba } from './color-contrast';

function paintedBackground(el: Element | null): Rgba {
  for (let node = el; node; node = node.parentElement) {
    const bg = getComputedStyle(node).backgroundColor;
    if (parseColor(bg)[3] > 0) return over(bg, parseColor('#ffffff'));
  }
  return parseColor('#ffffff');
}

afterEach(cleanup);

const MODES = [
  ['light', false, false],
  ['dark', true, false],
  ['ultra-dark', true, true],
] as const;

// The white thumb is the only on/off cue, so the hovered track must keep WCAG 1.4.11's 3:1 (#16).
describe.each(MODES)('%s unchecked Switch on hover', (_mode, isDark, isUltra) => {
  it('keeps 3:1 between the white thumb and the track inside a modal', async () => {
    render(
      <ConfigProvider theme={buildAntdThemeConfig(isDark, isUltra)}>
        <Modal open title="Add node" footer={null} transitionName="" maskTransitionName="">
          <Switch aria-label="Allow private address" />
        </Modal>
      </ConfigProvider>,
    );
    const track = document.querySelector<HTMLElement>('.ant-switch')!;
    await userEvent.hover(track);
    await Promise.all(track.getAnimations().map((a) => a.finished));
    expect(track.matches(':hover')).toBe(true);

    const trackColor = getComputedStyle(track).backgroundColor;
    const thumb = getComputedStyle(track.querySelector('.ant-switch-handle')!, '::before');
    const surface = paintedBackground(track.parentElement);
    const ratio = contrast(thumb.backgroundColor, over(trackColor, surface));
    expect(ratio, `thumb ${thumb.backgroundColor} on track ${trackColor}`).toBeGreaterThanOrEqual(
      3 - RATIO_EPSILON,
    );
  });
});

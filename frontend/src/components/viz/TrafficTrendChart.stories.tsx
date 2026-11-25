import type { Meta, StoryObj } from '@storybook/react-vite';
import { expect, waitFor } from 'storybook/test';

import { ThemeProvider } from '@/hooks/useTheme';
import type { TrafficSeriesPoint } from '@/schemas/traffic';
import TrafficTrendChart from './TrafficTrendChart';

const MB = 1024 * 1024;
const PHONE_DRAWER_WIDTH = 342;
const MIN_CHART_WIDTH = 280;
const AXIS_FONT = '11px system-ui, -apple-system, sans-serif';
const MIN_CLEAR_GAP = 8;
const LABEL_ALIGN_TOLERANCE = 1.5;

interface DrawnText {
  text: string;
  x: number;
}

// fillText calls since each canvas was last fully cleared, i.e. its current frame.
const drawnText = new WeakMap<HTMLCanvasElement, DrawnText[]>();

function recordCanvasText() {
  const proto = CanvasRenderingContext2D.prototype;
  const { fillText, clearRect } = proto;
  proto.fillText = function (this: CanvasRenderingContext2D, ...args: Parameters<typeof fillText>) {
    const [text, x, y] = args;
    const at = this.getTransform().transformPoint(new DOMPoint(x, y));
    const frame = drawnText.get(this.canvas) ?? [];
    frame.push({ text, x: at.x });
    drawnText.set(this.canvas, frame);
    fillText.apply(this, args);
  };
  proto.clearRect = function (
    this: CanvasRenderingContext2D,
    ...args: Parameters<typeof clearRect>
  ) {
    const [, , w, h] = args;
    if (w >= this.canvas.width && h >= this.canvas.height) drawnText.delete(this.canvas);
    clearRect.apply(this, args);
  };
  return () => {
    proto.fillText = fillText;
    proto.clearRect = clearRect;
  };
}

function makeSeries(labels: string[], futureFrom = labels.length): TrafficSeriesPoint[] {
  return labels.map((label, i) => {
    const down = Math.round((40 + 30 * Math.sin(i / 3)) * MB);
    const up = Math.round(down / 6);
    return { label, timestamp: i, down, up, total: down + up, future: i >= futureFrom };
  });
}

const dayLabels = Array.from({ length: 24 }, (_, h) => `${String(h).padStart(2, '0')}:00`);
const monthLabels = (month: string, days: number) =>
  Array.from({ length: days }, (_, d) => `${month}-${String(d + 1).padStart(2, '0')}`);

// Ink columns under the plot area; overlapping labels fuse into one run wider than any label.
function xAxisLabelRuns(root: HTMLElement) {
  const canvas = root.querySelector<HTMLCanvasElement>('.traffic-trend-host canvas');
  const over = root.querySelector<HTMLElement>('.traffic-trend-host .u-over');
  if (!canvas || !over) return null;
  const ctx = canvas.getContext('2d')!;
  const box = canvas.getBoundingClientRect();
  const dpr = canvas.width / box.width;
  const top = Math.ceil((over.getBoundingClientRect().bottom - box.top) * dpr) + 2;
  const { data } = ctx.getImageData(0, top, canvas.width, canvas.height - top);
  const inked = (x: number) => {
    for (let y = 0; y < canvas.height - top; y++) {
      if (data[(y * canvas.width + x) * 4 + 3] > 40) return true;
    }
    return false;
  };
  const runs: [number, number][] = [];
  for (let x = 0; x < canvas.width; x++) {
    if (!inked(x)) continue;
    const last = runs[runs.length - 1];
    if (last && x - last[1] <= 4 * dpr) last[1] = x;
    else runs.push([x, x]);
  }
  ctx.save();
  ctx.font = AXIS_FONT;
  const labelWidth = Math.max(ctx.measureText('00:00').width, ctx.measureText('11-30').width);
  ctx.restore();
  return {
    runs: runs.map(([a, b]) => [a / dpr, b / dpr] as const),
    canvasWidth: box.width,
    labelWidth,
  };
}

function drawnXLabels(root: HTMLElement, labels: string[]) {
  const canvas = root.querySelector<HTMLCanvasElement>('.traffic-trend-host canvas')!;
  const over = root.querySelector<HTMLElement>('.traffic-trend-host .u-over')!;
  const box = canvas.getBoundingClientRect();
  const dpr = canvas.width / box.width;
  const known = new Set(labels);
  return {
    drawn: (drawnText.get(canvas) ?? [])
      .filter(({ text }) => known.has(text))
      .map(({ text, x }) => ({ text, x: x / dpr })),
    plotLeft: over.getBoundingClientRect().left - box.left,
    plotRight: over.getBoundingClientRect().right - box.left,
  };
}

// The first and final buckets must be drawn as text at the plot edges, each matching its own ink run.
async function expectEdgeLabelsDrawn(root: HTMLElement, series: TrafficSeriesPoint[]) {
  const labels = series.map((pt) => pt.label);
  const { runs } = xAxisLabelRuns(root)!;
  const { drawn, plotLeft, plotRight } = drawnXLabels(root, labels);
  await expect(drawn.at(0)?.text).toBe(labels.at(0));
  await expect(drawn.at(-1)?.text).toBe(labels.at(-1));
  await expect(drawn.length).toBe(runs.length);
  const center = ([start, end]: readonly [number, number]) => (start + end) / 2;
  await expect(Math.abs(drawn[0]!.x - plotLeft)).toBeLessThanOrEqual(LABEL_ALIGN_TOLERANCE);
  await expect(Math.abs(drawn[drawn.length - 1]!.x - plotRight)).toBeLessThanOrEqual(
    LABEL_ALIGN_TOLERANCE,
  );
  for (const [i, { x }] of drawn.entries()) {
    await expect(Math.abs(center(runs[i]!) - x)).toBeLessThanOrEqual(LABEL_ALIGN_TOLERANCE);
  }
}

async function expectReadableXAxis(root: HTMLElement, series: TrafficSeriesPoint[]) {
  await waitFor(() => expect(xAxisLabelRuns(root)?.runs.length ?? 0).toBeGreaterThan(1));
  const { runs, canvasWidth, labelWidth } = xAxisLabelRuns(root)!;
  await expect(runs.length).toBeGreaterThanOrEqual(4);
  for (const [start, end] of runs) {
    await expect(end - start).toBeLessThanOrEqual(labelWidth + 2);
  }
  for (let i = 1; i < runs.length; i++) {
    await expect(runs[i]![0] - runs[i - 1]![1]).toBeGreaterThanOrEqual(MIN_CLEAR_GAP);
  }
  await expect(runs[0]![0]).toBeGreaterThan(0);
  await expect(runs[runs.length - 1]![1]).toBeLessThan(canvasWidth - 1);
  await expectEdgeLabelsDrawn(root, series);
}

const meta = {
  title: 'Viz/TrafficTrendChart',
  component: TrafficTrendChart,
  tags: ['autodocs'],
  beforeEach: recordCanvasText,
  decorators: [
    (Story, { parameters }) => (
      <ThemeProvider>
        <div style={{ width: (parameters.chartWidth as number | undefined) ?? '100%' }}>
          <Story />
        </div>
      </ThemeProvider>
    ),
  ],
  parameters: {
    docs: {
      description: {
        component:
          'Download / upload time series (uPlot) used by the traffic drawers. X-axis labels thin out to the available width and always keep the first and last bucket, so a 390px phone drawer never overlaps or clips them.',
      },
    },
  },
  argTypes: {
    series: { description: 'Buckets oldest to newest; `future` buckets are left blank.' },
    height: { description: 'Canvas height in pixels.' },
    ariaLabel: { description: 'Accessible name for the chart image.' },
  },
  args: { series: makeSeries(dayLabels, 16), height: 200, ariaLabel: 'Traffic trend' },
} satisfies Meta<typeof TrafficTrendChart>;

export default meta;

type Story = StoryObj<typeof meta>;

export const Day: Story = {};

export const PhoneDay: Story = {
  parameters: { chartWidth: PHONE_DRAWER_WIDTH },
  play: async ({ canvasElement, args }) => expectReadableXAxis(canvasElement, args.series),
};

// 28 buckets put the last label three buckets after a regular tick.
export const PhoneFebruary: Story = {
  args: { series: makeSeries(monthLabels('02', 28), 20) },
  parameters: { chartWidth: PHONE_DRAWER_WIDTH },
  play: async ({ canvasElement, args }) => expectReadableXAxis(canvasElement, args.series),
};

export const MinWidthMonth: Story = {
  args: { series: makeSeries(monthLabels('11', 30), 25) },
  parameters: { chartWidth: MIN_CHART_WIDTH },
  play: async ({ canvasElement, args }) => expectReadableXAxis(canvasElement, args.series),
};

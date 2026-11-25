import type { Meta, StoryObj } from '@storybook/react-vite';
import { expect, fn, within } from 'storybook/test';

import type { TrafficAccountLandingItem, TrafficLandingColumn } from '@/schemas/traffic';
import LandingMatrixTable from './LandingMatrixTable';

const MB = 1024 * 1024;
const GB = 1024 * MB;

const landings: TrafficLandingColumn[] = [
  { tag: 'to-exit-a', label: 'exit-a', up: 0, down: 2 * GB, total: 2 * GB, sharePct: 50 },
  { tag: 'to-exit-b', label: 'exit-b', up: 0, down: GB, total: GB, sharePct: 25 },
  { tag: 'to-exit-c', label: 'exit-c', up: 0, down: 0, total: 0, sharePct: 0 },
];

const node = (nodeId: number, nodeName: string, total: number, sharePct: number) => ({
  nodeId,
  nodeName,
  status: 'online',
  up: 0,
  down: total,
  total,
  sharePct,
  deleted: false,
});

const items: TrafficAccountLandingItem[] = [
  {
    accountId: 1,
    name: 'alice',
    enable: true,
    online: true,
    upSpeed: 64 * 1024,
    downSpeed: 512 * 1024,
    up: 0,
    down: 3 * GB,
    total: 3 * GB,
    sharePct: 75,
    byLanding: {
      'to-exit-a': { up: 0, down: GB, total: GB, sharePct: 33.33, assigned: true },
      'to-exit-b': { up: 0, down: GB, total: GB, sharePct: 33.33, assigned: true },
      'to-exit-c': { up: 0, down: 0, total: 0, sharePct: 0, assigned: false },
    },
    legacyUp: 0,
    legacyDown: GB,
    legacyTotal: GB,
    nodes: [
      node(0, 'Local', 2 * GB, 66.67),
      node(1, 'edge-1', 0.6 * GB, 20),
      node(2, 'edge-2', 0.3 * GB, 10),
      node(3, 'edge-3', 0.1 * GB, 3.33),
    ],
  },
  {
    accountId: 2,
    name: 'a-very-long-logical-user-name-that-must-truncate',
    enable: false,
    online: false,
    upSpeed: 0,
    downSpeed: 0,
    up: 0,
    down: GB,
    total: GB,
    sharePct: 25,
    byLanding: {
      'to-exit-a': { up: 0, down: GB, total: GB, sharePct: 100, assigned: true },
      'to-exit-b': { up: 0, down: 0, total: 0, sharePct: 0, assigned: false },
      'to-exit-c': { up: 0, down: 0, total: 0, sharePct: 0, assigned: true },
    },
    legacyUp: 0,
    legacyDown: 0,
    legacyTotal: 0,
    nodes: [node(1, 'edge-1', GB, 100)],
  },
];

const meta = {
  title: 'Traffic/LandingMatrixTable',
  component: LandingMatrixTable,
  tags: ['autodocs'],
  parameters: {
    docs: {
      description: {
        component:
          'Logical user × landing traffic matrix on the Traffic page. "—" means the landing is not assigned to the user; "0 B" means it is assigned but carried no traffic. Pre-split history stays in its own column and is never apportioned to landings.',
      },
    },
  },
  argTypes: {
    landings: { description: 'Landing columns in the order the API returns them.' },
    items: { description: 'One row per logical user for the current page.' },
    showLegacy: {
      description: 'Show the Unsplit / History column (API `hasUnattributedHistory`).',
    },
    loading: { description: 'Show the table loading overlay.' },
    onOpenAccount: { description: 'Called with the row when a user name is clicked.' },
  },
  args: {
    landings,
    items,
    showLegacy: true,
    onOpenAccount: fn(),
  },
} satisfies Meta<typeof LandingMatrixTable>;

export default meta;

type Story = StoryObj<typeof meta>;

export const WithHistory: Story = {
  play: async ({ canvasElement, args, userEvent }) => {
    const head = within(canvasElement.querySelector<HTMLElement>('thead.ant-table-thead')!);
    await expect(head.getByTestId('traffic-legacy-col')).toBeVisible();
    const canvas = within(canvasElement);
    await expect(canvas.getByTestId('traffic-cell-1-to-exit-c')).toHaveTextContent(/^—$/);
    await expect(canvas.getByTestId('traffic-cell-2-to-exit-b')).toHaveTextContent(/^—$/);
    await expect(canvas.getByTestId('traffic-cell-2-to-exit-c')).toHaveTextContent(/^0 B$/);
    await expect(canvas.getByTestId('traffic-legacy-1')).toHaveTextContent('1.00 GB');
    await userEvent.click(canvas.getByTestId('traffic-account-open-1'));
    await expect(args.onOpenAccount).toHaveBeenCalledWith(items[0]);
  },
};

export const WithoutHistory: Story = {
  args: { showLegacy: false },
  play: async ({ canvasElement }) => {
    await expect(within(canvasElement).queryByTestId('traffic-legacy-col')).toBeNull();
  },
};

export const Loading: Story = {
  args: { loading: true },
};

const idleItems: TrafficAccountLandingItem[] = [
  {
    ...items[1]!,
    accountId: 3,
    name: 'idle-user',
    enable: true,
    down: 0,
    total: 0,
    sharePct: 0,
    byLanding: {
      'to-exit-a': { up: 0, down: 0, total: 0, sharePct: 0, assigned: true },
      'to-exit-b': { up: 0, down: 0, total: 0, sharePct: 0, assigned: false },
    },
    nodes: [],
  },
];

export const DarkIdleAndUnassigned: Story = {
  globals: { theme: 'dark' },
  args: { items: idleItems },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement);
    await expect(canvas.getByText('Idle')).toHaveClass('ant-typography-secondary');
    await expect(canvas.getByTestId('traffic-cell-3-to-exit-a')).toHaveTextContent(/^0 B$/);
    await expect(canvas.getByTestId('traffic-cell-3-to-exit-b')).toHaveTextContent(/^—$/);
    await expect(canvas.getByTestId('traffic-cell-3-to-exit-c')).toHaveTextContent(/^—$/);
    await expect(canvas.getByTestId('traffic-legacy-3')).toHaveTextContent(/^0 B$/);
  },
};

// Share %, 11px node-chip shares and +N use the tertiary token; axe fails them below 4.5:1 in dark.
export const DarkSharesAndNodeChips: Story = {
  globals: { theme: 'dark' },
  play: async ({ canvasElement }) => {
    const canvas = within(canvasElement);
    await expect(canvas.getByTestId('traffic-cell-1-to-exit-a')).toHaveTextContent('33.33%');
    await expect(canvas.getByTestId('traffic-total-1')).toHaveTextContent('75%');
    await expect(canvas.getByTestId('traffic-nodes-1')).toHaveTextContent(/20%.*\+1/);
  },
};

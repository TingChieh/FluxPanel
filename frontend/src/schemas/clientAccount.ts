import type { z } from 'zod';
import { ClientAccountChildSummarySchema, ClientAccountViewSchema } from '@/generated/zod';

export { ClientAccountChildSummarySchema, ClientAccountViewSchema };

export type ClientAccountView = z.infer<typeof ClientAccountViewSchema>;
export type ClientAccountChildSummary = z.infer<typeof ClientAccountChildSummarySchema>;

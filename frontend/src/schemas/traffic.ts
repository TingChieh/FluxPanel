import { z } from 'zod';
import {
  LiveSpeedSchema,
  TrafficAccountChildItemSchema,
  TrafficAccountDetailResponseSchema,
  TrafficAccountLandingItemSchema,
  TrafficClientBreakdownItemSchema,
  TrafficClientDetailResponseSchema,
  TrafficClientLandingItemSchema,
  TrafficClientRankItemSchema,
  TrafficClientsPageResponseSchema,
  TrafficLandingBreakdownItemSchema,
  TrafficLandingCellSchema,
  TrafficLandingColumnSchema,
  TrafficLandingSeriesSchema,
  TrafficLandingsResponseSchema,
  TrafficNodeBreakdownItemSchema,
  TrafficNodeDetailResponseSchema,
  TrafficNodeRankItemSchema,
  TrafficOverviewResponseSchema,
  TrafficOverviewSummarySchema,
  TrafficSeriesPointSchema,
  TrafficSummaryMetricsSchema,
} from '@/generated/zod';

export {
  LiveSpeedSchema,
  TrafficAccountChildItemSchema,
  TrafficAccountDetailResponseSchema,
  TrafficAccountLandingItemSchema,
  TrafficClientBreakdownItemSchema,
  TrafficClientDetailResponseSchema,
  TrafficClientLandingItemSchema,
  TrafficClientRankItemSchema,
  TrafficClientsPageResponseSchema,
  TrafficLandingBreakdownItemSchema,
  TrafficLandingCellSchema,
  TrafficLandingColumnSchema,
  TrafficLandingSeriesSchema,
  TrafficLandingsResponseSchema,
  TrafficNodeBreakdownItemSchema,
  TrafficNodeDetailResponseSchema,
  TrafficNodeRankItemSchema,
  TrafficOverviewResponseSchema,
  TrafficOverviewSummarySchema,
  TrafficSeriesPointSchema,
  TrafficSummaryMetricsSchema,
};

export const TrafficPeriodSchema = z.enum(['day', 'week', 'month']);
export const TrafficSortSchema = z.enum(['traffic', 'speed']);

export type TrafficPeriod = z.infer<typeof TrafficPeriodSchema>;
export type TrafficSort = z.infer<typeof TrafficSortSchema>;
export type LiveSpeed = z.infer<typeof LiveSpeedSchema>;
export type TrafficSeriesPoint = z.infer<typeof TrafficSeriesPointSchema>;
export type TrafficSummaryMetrics = z.infer<typeof TrafficSummaryMetricsSchema>;
export type TrafficOverviewSummary = z.infer<typeof TrafficOverviewSummarySchema>;
export type TrafficClientRankItem = z.infer<typeof TrafficClientRankItemSchema>;
export type TrafficNodeRankItem = z.infer<typeof TrafficNodeRankItemSchema>;
export type TrafficOverviewResponse = z.infer<typeof TrafficOverviewResponseSchema>;
export type TrafficClientsPageResponse = z.infer<typeof TrafficClientsPageResponseSchema>;
export type TrafficNodeBreakdownItem = z.infer<typeof TrafficNodeBreakdownItemSchema>;
export type TrafficClientLandingItem = z.infer<typeof TrafficClientLandingItemSchema>;
export type TrafficClientDetailResponse = z.infer<typeof TrafficClientDetailResponseSchema>;
export type TrafficClientBreakdownItem = z.infer<typeof TrafficClientBreakdownItemSchema>;
export type TrafficNodeDetailResponse = z.infer<typeof TrafficNodeDetailResponseSchema>;
export type TrafficLandingCell = z.infer<typeof TrafficLandingCellSchema>;
export type TrafficLandingColumn = z.infer<typeof TrafficLandingColumnSchema>;
export type TrafficAccountLandingItem = z.infer<typeof TrafficAccountLandingItemSchema>;
export type TrafficLandingsResponse = z.infer<typeof TrafficLandingsResponseSchema>;
export type TrafficLandingBreakdownItem = z.infer<typeof TrafficLandingBreakdownItemSchema>;
export type TrafficAccountChildItem = z.infer<typeof TrafficAccountChildItemSchema>;
export type TrafficAccountDetailResponse = z.infer<typeof TrafficAccountDetailResponseSchema>;
export type TrafficLandingSeries = z.infer<typeof TrafficLandingSeriesSchema>;

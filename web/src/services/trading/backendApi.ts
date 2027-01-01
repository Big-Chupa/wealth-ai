import { isAxiosError } from 'axios';
import { apiClient } from '../../utils/apiClient';

export interface BackendNextSlot {
  entry_ts: number | null;
  entry_wat: string;
  session: string | null;
  slot_ts: number | null;
  slot_wat: string;
  scan_start_ts?: number | null;
}

export interface BackendHealth {
  status: string;
  server_ts: number;
  wat_time: string;
  session: string | null;
  next_slot: BackendNextSlot;
  demo_only: boolean;
  paper_mode: boolean;
  halted: boolean;
  stake_ladder: number[];
  ntp_ok: boolean;
  ntp_error?: string | null;
  background_workers_enabled?: boolean;
  automatic_training_enabled?: boolean;
}

export interface BackendLoginResponse {
  authenticated: boolean;
  expires_ts?: number;
  mode?: string;
}

export interface BackendEvent {
  type: string;
  [key: string]: unknown;
}

export interface RecordedSignal {
  id: string;
  pair: string;
  direction: 'BUY' | 'SELL';
  slot_ts: number;
  entry_ts: number;
  expiry_min: number;
  paper: boolean;
  signal_only?: boolean;
  ema_confirmation?: { passed: boolean; ema9: number | null; ema21: number | null };
  checks?: Record<string, boolean>;
  quality?: { agree: number; against: number; votes: Record<string, number> };
  candles_1m?: { ts: number; open: number; high: number; low: number; close: number }[];
}

export interface RecordedTrade {
  signal: string;
  level: number;
  pair: string | null;
  direction: string | null;
  entry_ts: number | null;
  expiry: number | null;
  placed: string | null;
  position_id: string | null;
  stake: number;
  order_status: string;
  result: string;
  profit: number | null;
}

export interface DerivSlot {
  entry_ts: number;
  status: string;
  source: 'strategy' | 'test';
  symbol?: string | null;
  direction?: 'BUY' | 'SELL' | null;
}

export interface DerivDemoStatus {
  server_ts: number;
  stale_after_seconds: number;
  snapshot: {
    account_mode: 'DEMO';
    currency: 'USD';
    heartbeat_ts: number;
    phase: 'waiting' | 'scanning' | 'settlement';
    emergency_stopped: boolean;
    next_entry_ts: number;
    last_slot: DerivSlot | null;
    recent_slots?: DerivSlot[];
    unresolved_orders: number;
    risk?: {
      stake_cents: number;
      expiry_seconds: number;
      max_order_stake_cents: number;
      max_session_stake_cents: number;
      max_session_orders: number;
      daily_target_cents: number;
      window_start_hours: number[];
    };
    settled_trades: {
      entry_ts: number;
      symbol: string;
      direction: 'BUY' | 'SELL';
      expiry_seconds: number;
      stake_cents: number;
      profit_cents: number;
      source: 'strategy' | 'test';
    }[];
  } | null;
}

export interface DerivTelegramStatus {
  configured: boolean;
  automatic: boolean;
  can_send: boolean;
  preview: {session_start_ts: number; text: string} | null;
  deliveries: {status: string; message_id: number | null; updated_ts: number}[];
}

export interface DashboardSummary {
  can_operate?: boolean;
  auth_required?: boolean;
  manual_scan_available?: boolean;
  strategy: { name: string; timeframes: number[] };
  broker_connected: boolean | null;
  account_type: string | null;
  training_verified: boolean;
  market_verified: boolean;
  open_assets: number | null;
  last_market_success_ts: number | null;
  last_training_check_ts?: number | null;
  counts: {total: number; buys: number; sells: number; no_signal_slots: number; stake_exposure: number};
  performance: {
    days: number;
    trade_count: number;
    wins: number;
    losses: number;
    unresolved_trades: number;
    actual_profit_loss: number | null;
    win_rate: number | null;
  };
  signal_scanner?: {
    status: string;
    heartbeat_ts: number | null;
    market_data: string;
    last_successful_scan_ts: number | null;
    last_failed_scan_ts: number | null;
    last_issue: { status: string; reason: string; completed_ts: number } | null;
    telegram_configured: boolean;
    telegram_delivery: { status: string; updated_ts: number } | null;
  };
  latest_ema_check?: { pair: string; direction: string; checked_ts: number; passed: boolean } | null;
  execution_policy?: {
    active: { name: string; start_ts: number; end_ts: number } | null;
    next: { name: string; start_ts: number; end_ts: number };
    target: number;
    realised_profit: number;
    remaining: number;
    profit_complete: boolean;
    target_reached: boolean;
    paused: boolean;
    stake: number;
  };
  automatic_training?: {
    enabled: boolean;
    worker?: { status: string; healthy: boolean; phase: string; last_successful_tick_ts: number | null };
    target: number;
    max_orders: number;
    max_stake: number;
    max_order_stake: number;
    session: {
      name: string;
      start_ts: number;
      end_ts: number;
      reservations: number;
      reserved_stake: number;
      confirmed_orders: number;
      wins: number;
      losses: number;
      settled_profit_loss: number | null;
    } | null;
  };
  performance_periods?: { today: number | null; last_7_days: number | null; last_30_days: number | null };
  risk: {
    status: string;
    max_trades: number;
    trades_used: number;
    max_total_stake: number;
    stake_reserved: number;
    next_order_stake: number;
    daily_risk_available: boolean;
    daily_risk: { realized_loss: number; reserved: number; budget: number } | null;
    blockers: string[];
    emergency_stopped: boolean;
    paused: boolean;
    demo_test_enabled: boolean;
  };
}

export interface TrainingSlot {
  slot_ts: number;
  entry_ts: number;
  session_key: string;
  status: string;
  reason: string;
  rejection_counts?: Record<string, number>;
}

export interface TelegramDelivery {
  report_key: string;
  kind: string;
  status: string;
  attempts: number;
  message_id: number | null;
  error: string | null;
  updated_ts: number;
}

export interface TelegramStatus {
  configuration: {
    bot_configured: boolean;
    client_configured: boolean;
    owner_configured: boolean;
    destinations_distinct: boolean;
  };
  deliveries: TelegramDelivery[];
}

export type ExecutionSetting = 'stake' | 'daily_profit_target';

export const backendApi = {
  saveExecutionSetting: async (setting: ExecutionSetting, amount: number) =>
    (await apiClient.post<{setting: ExecutionSetting; amount: number}>('/training/settings', {setting, amount})).data,
  stopAutomaticTraining: async () =>
    (await apiClient.post<{emergency_stopped: boolean}>('/training/stop', {confirm_stop: true})).data,
  clearAutomaticTrainingStop: async () =>
    (await apiClient.post<{emergency_stopped: boolean}>('/training/stop/clear', {confirm_clear: true})).data,
  getTrainingSlots: async () => {
    try {
      return (await apiClient.get<{slots: TrainingSlot[]}>('/training/slots', {params: {limit: 25}})).data.slots;
    } catch (error) {
      if (isAxiosError(error) && error.response?.status === 404) return null;
      throw error;
    }
  },
  getDashboardSummary: async () =>
    (await apiClient.get<DashboardSummary>('/dashboard/summary')).data,
  getSignals: async () =>
    (await apiClient.get<{signals: RecordedSignal[]}>('/signals/latest', { params: { limit: 100 } })).data.signals,
  getTrades: async () =>
    (await apiClient.get<{trades: RecordedTrade[]}>('/trades')).data.trades,
  getDerivStatus: async (signal?: AbortSignal) => {
    const {data} = await apiClient.get<DerivDemoStatus>('/deriv/status', {timeout: 8000, signal});
    if (!Number.isFinite(data?.server_ts) || !Number.isFinite(data?.stale_after_seconds) || (
      data.snapshot !== null && (data.snapshot?.account_mode !== 'DEMO' || !Array.isArray(data.snapshot.settled_trades))
    )) throw new Error('The Deriv demo feed returned an invalid response.');
    return data;
  },
  getDerivTelegramStatus: async (signal?: AbortSignal) => {
    const {data} = await apiClient.get<DerivTelegramStatus>('/deriv/telegram', {timeout: 5000, signal});
    if (!Array.isArray(data?.deliveries)) throw new Error('The Deriv Telegram feed returned an invalid response.');
    return data;
  },
  sendDerivTelegramReport: async (session_start_ts: number) =>
    (await apiClient.post<{message_id: number}>('/deriv/telegram/report',
      {session_start_ts, confirm_client_delivery: true}, {timeout: 35000})).data,
  getTelegramStatus: async () =>
    (await apiClient.get<TelegramStatus>('/telegram/status')).data,
  verifyBroker: async () =>
    (await apiClient.post<{
      market_data: {ok: boolean; errors: string[]};
      training_balance_verified: boolean;
      account_error: string | null;
    }>('/demo-test/verify', null, { timeout: 60000 })).data,
  scan: async () =>
    (await apiClient.post<{signal: RecordedSignal | null; message: string; order_submitted: false}>(
      '/signals/scan', null, { timeout: 240000 }
    )).data,
  sendReport: async (kind: 'system' | 'signal', signalId?: string) =>
    (await apiClient.post<{message_id: number}>('/telegram/report', {
      kind, signal_id: signalId, confirm_client_delivery: true,
    }, { timeout: 35000 })).data,
  getHealth: async (): Promise<BackendHealth> =>
    (await apiClient.get<BackendHealth>('/health')).data,
  login: async (password: string): Promise<BackendLoginResponse> =>
    (await apiClient.post<BackendLoginResponse>('/auth/login', { password, cookie_only: true })).data,
  logout: async () => { await apiClient.post('/auth/logout'); },
};

export function isUnauthorizedError(error: unknown): boolean {
  return isAxiosError(error) && error.response?.status === 401;
}

export function getErrorMessage(error: unknown): string {
  if (isAxiosError(error)) {
    const detail = error.response?.data?.detail;
    if (typeof detail === 'string') {
      return detail;
    }
    return error.message || 'The backend request failed.';
  }
  return error instanceof Error ? error.message : 'An unexpected backend error occurred.';
}

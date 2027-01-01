import { isAxiosError } from 'axios';
import { apiClient } from '../../utils/apiClient';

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

export const backendApi = {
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
  login: async (password: string) =>
    (await apiClient.post<{authenticated: boolean}>('/auth/login', { password, cookie_only: true })).data,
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

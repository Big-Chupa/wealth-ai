import React, { useCallback, useEffect, useRef, useState } from 'react';
import { Icon } from '../components/common/Icon';
import { BrandLogo } from '../components/common/BrandLogo';
import { AuthPromptModal } from '../components/common/AuthPromptModal';
import { COLORS } from '../theme/colors';
import { APP_CONFIG } from '../config/env';
import { backendApi, getErrorMessage, isUnauthorizedError } from '../services/trading/backendApi';
import type {
  BackendHealth, DashboardSummary, DerivDemoStatus, ExecutionSetting, RecordedSignal, RecordedTrade, TelegramStatus, TrainingSlot,
} from '../services/trading/backendApi';
import { createLiveStreamService, type ConnectionStatus } from '../services/trading/liveStreamService';

const PANELS = ['Overview', 'Signals', 'Trades', 'System', 'Risk', 'Telegram'] as const;
type Panel = typeof PANELS[number];
const PANEL_HASHES: Record<Panel, string> = {
  Overview: '#dashboard', Signals: '#signals', Trades: '#trades', System: '#system', Risk: '#risk', Telegram: '#telegram',
};

function panelFromLocation(): Panel {
  return PANELS.find((item) => PANEL_HASHES[item] === window.location.hash) ?? 'Overview';
}

function openPanel(panel: Panel) {
  window.location.hash = PANEL_HASHES[panel];
}
const NAV_ICONS = ['grid', 'activity', 'list', 'server', 'shield', 'send'] as const;
const READ_ONLY_PREVIEW = APP_CONFIG.readOnlyPreview;
type Report = { kind: 'system' | 'signal'; id?: string };
type Snapshot = {
  health: BackendHealth;
  summary: DashboardSummary;
  signals: RecordedSignal[];
  trades: RecordedTrade[];
  telegram: TelegramStatus;
  slots: TrainingSlot[] | null;
  deriv: (DerivDemoStatus & {loadedAt: number}) | null;
  derivFeedAvailable: boolean;
  loadedAt: number;
};

function timestamp(value: number | null | undefined): string {
  if (value == null) return 'N/A';
  const date = new Date((value + 3600) * 1000);
  return Number.isNaN(date.getTime()) ? 'N/A' : date.toISOString().slice(0, 19).replace('T', ' ') + ' WAT';
}

function money(value: number | null | undefined): string {
  if (value == null || !Number.isFinite(value)) return 'N/A';
  return (value < 0 ? '-$' : '$') + Math.abs(value).toFixed(2);
}

function clock(value: number): string {
  return timestamp(value).slice(11, 19);
}

function CandleChart({ signal }: {signal?: RecordedSignal}) {
  const candles = signal?.candles_1m?.filter(({open, high, low, close, ts}) =>
    [open, high, low, close, ts].every(Number.isFinite) && low <= Math.min(open, close) &&
    high >= Math.max(open, close));
  if (!candles?.length) {
    return (
      <div className={["chart", "chartEmpty"].filter(Boolean).join(" ")}>
        <Icon name="bar-chart-2" size={28} color={COLORS.textDim} />
        <span className="muted">No candle snapshot for this signal.</span>
      </div>
    );
  }
  const max = Math.max(...candles.map(({high}) => high));
  const min = Math.min(...candles.map(({low}) => low));
  const y = (price: number) => max === min ? 50 : 5 + (max - price) / (max - min) * 90;
  return <>
    <div className="chart" aria-label={'Recorded one-minute candles for ' + signal?.pair}>
      {[20, 40, 60, 80].map((line) => <div key={line} className="gridLine" style={{top: `${line}%`}} />)}
      {candles.map((candle) => {
        const color = candle.close >= candle.open ? COLORS.candleGreen : COLORS.candleRed;
        return <div key={candle.ts} className="candle">
          <div className="wick" style={{backgroundColor: color, top: `${y(candle.high)}%`,
            height: `${y(candle.low) - y(candle.high)}%`}} />
          <div className="candleBody" style={{backgroundColor: color, top: `${y(Math.max(candle.open, candle.close))}%`,
            height: `${Math.max(0.6, Math.abs(y(candle.open) - y(candle.close)))}%`}} />
        </div>;
      })}
    </div>
    <div className="chartAxis">
      <span className="muted">{clock(candles[0].ts)} WAT</span>
      <span className="muted">{clock(candles[candles.length - 1].ts)} WAT</span>
    </div>
  </>;
}

function signalValidity(signal: RecordedSignal, now: number): string {
  if (!signal.checks || ['last_1m_candle', 'm5_trend', 'm15_trend'].some((name) => !signal.checks?.[name])) {
    return 'REJECTED · checker evidence incomplete';
  }
  if (![1, 2].includes(signal.expiry_min) || !Number.isFinite(signal.entry_ts)) return 'REJECTED';
  if (now > signal.entry_ts + 3) return 'EXPIRED · entry window closed';
  if (now < signal.entry_ts - 60) return 'NEW · awaiting entry window';
  return 'VALID · strategy checks passed';
}

function Card({ title, children }: React.PropsWithChildren<{ title: string }>) {
  return <section className="card"><h2 className="cardTitle">{title}</h2>{children}</section>;
}

function Detail({ label, value }: {label: string; value: React.ReactNode}) {
  return <div className="detail"><span className="label">{label}</span><span className="value">{value}</span></div>;
}

function Action({ label, onPress, disabled = false }: {label: string; onPress: () => void; disabled?: boolean}) {
  return (
    <button type="button" onClick={onPress} disabled={disabled} className="button buttonText">
      {label}
    </button>
  );
}

function Signal({ signal, strategy, now }: { signal: RecordedSignal; strategy: DashboardSummary['strategy']; now: number }) {
  return (
    <Card title={signal.pair}>
      <span className={["direction", signal.direction === 'BUY' ? "good" : "bad"].filter(Boolean).join(" ")}>
        {signal.direction} · {signal.signal_only ? 'SIGNAL ONLY' : signal.paper ? 'PAPER' : 'DEMO'}
      </span>
      <Detail label="Validity" value={signalValidity(signal, now)} />
      <Detail label="Signal slot" value={timestamp(signal.slot_ts)} />
      <Detail label="Planned entry" value={timestamp(signal.entry_ts)} />
      <Detail label="Expiry" value={signal.expiry_min + ' min'} />
      <Detail label="Timeframes" value={strategy.timeframes.map((size) => size + 'm').join(' · ')} />
      <Detail label="Strategy" value={strategy.name} />
      <Detail label="Recorded" value="Yes" />
      <Detail label="EMA 9/21" value={signal.ema_confirmation?.passed
        ? (`Confirmed · ${signal.ema_confirmation.ema9?.toFixed(6)} / ${signal.ema_confirmation.ema21?.toFixed(6)}`)
        : signal.ema_confirmation ? 'Failed' : 'Unavailable'} />
      {signal.quality && (
        <>
          <Detail label="Confluence" value={signal.quality.agree + ' for / ' + signal.quality.against + ' against'} />
          <span className="muted">
            {Object.entries(signal.quality.votes).map(([name, vote]) =>
              name + ': ' + (vote === 1 ? 'for' : vote === -1 ? 'against' : 'neutral')).join(' · ')}
          </span>
        </>
      )}
    </Card>
  );
}

export const DashboardScreen: React.FC = () => {
  const [pair, setPair] = useState<string | null>(null);
  const [expiry, setExpiry] = useState<number | null>(null);
  const [filterMenu, setFilterMenu] = useState<'pair' | 'expiry' | null>(null);
  const [panel, setPanel] = useState(panelFromLocation);
  const [data, setData] = useState<Snapshot | null>(null);
  const [busy, setBusy] = useState<string | null>(null);
  const pending = useRef(false);
  const refreshRevision = useRef(0);
  const stream = useRef<ReturnType<typeof createLiveStreamService> | null>(null);
  const [streamStatus, setStreamStatus] = useState<ConnectionStatus>('connecting');
  const [refreshError, setRefreshError] = useState(false);
  const [notice, setNotice] = useState<string | null>(null);
  const [failure, setFailure] = useState<string | null>(null);
  const [connected, setConnected] = useState(false);
  const [auth, setAuth] = useState(false);
  const [switchingAccess, setSwitchingAccess] = useState(false);
  const [authError, setAuthError] = useState<string | null>(null);
  const [authenticating, setAuthenticating] = useState(false);
  const [report, setReport] = useState<Report | null>(null);
  const [confirmStop, setConfirmStop] = useState(false);
  const [confirmClear, setConfirmClear] = useState(false);
  const [now, setNow] = useState(() => Date.now() / 1000);

  useEffect(() => {
    const onNavigation = () => {
      setPanel(panelFromLocation());
      setReport(null);
      setFilterMenu(null);
      setConfirmStop(false);
      setConfirmClear(false);
    };
    window.addEventListener('hashchange', onNavigation);
    return () => window.removeEventListener('hashchange', onNavigation);
  }, []);

  const refresh = useCallback(async () => {
    const revision = ++refreshRevision.current;
    let health: BackendHealth;
    try {
      health = await backendApi.getHealth();
    } catch (error) {
      if (revision === refreshRevision.current) setConnected(false);
      throw error;
    }
    const [summary, signals, trades, telegram, slots, deriv] = await Promise.all([
      backendApi.getDashboardSummary(), backendApi.getSignals(),
      backendApi.getTrades(), backendApi.getTelegramStatus(), backendApi.getTrainingSlots(),
      backendApi.getDerivStatus().catch(() => null),
    ]);
    if (revision === refreshRevision.current) {
      setConnected(true);
      setRefreshError(false);
      const loadedAt = Date.now() / 1000;
      setData((previous) => ({health, summary, signals, trades, telegram, slots, loadedAt,
        deriv: deriv ? {...deriv, loadedAt} : previous?.deriv ?? null, derivFeedAvailable: deriv !== null}));
    }
  }, []);

  const run = useCallback(async (label: string, action?: () => Promise<string>) => {
    if (pending.current) return;
    pending.current = true;
    setBusy(label);
    setNotice(null);
    setFailure(null);
    try {
      try {
        if (action) setNotice(await action());
      } finally {
        await refresh();
      }
    } catch (error) {
      if (isUnauthorizedError(error)) setAuth(true);
      setFailure(getErrorMessage(error));
    } finally {
      pending.current = false;
      setBusy(null);
    }
  }, [refresh]);

  useEffect(() => {
    void run('Loading dashboard');
    let queued: ReturnType<typeof setTimeout> | null = null;
    let fetching = false;
    let refreshAgain = false;
    const requestSnapshot = () => {
      if (fetching) { refreshAgain = true; return; }
      if (queued || pending.current) return;
      queued = setTimeout(() => {
        queued = null;
        if (pending.current) return;
        fetching = true;
        void refresh().catch((error) => {
          setRefreshError(true);
          if (isUnauthorizedError(error)) setAuth(true);
        }).finally(() => {
          fetching = false;
          if (refreshAgain) { refreshAgain = false; requestSnapshot(); }
        });
      }, 300);
    };
    const connection = createLiveStreamService({
      onEvent: requestSnapshot,
      onStatusChange: setStreamStatus,
      onAuthenticationRequired: () => setAuth(true),
      onReconnect: requestSnapshot,
      onError: () => undefined,
    });
    stream.current = connection;
    connection.start();
    const onVisibilityChange = () => {
      if (document.visibilityState === 'visible') {
        connection.restart();
        requestSnapshot();
      } else {
        connection.stop();
        setStreamStatus('offline');
      }
    };
    document.addEventListener('visibilitychange', onVisibilityChange);
    const clock = setInterval(() => setNow(Date.now() / 1000), 1000);
    const refreshTimer = setInterval(() => {
      if (document.visibilityState === 'visible') requestSnapshot();
    }, 15000);
    return () => {
      document.removeEventListener('visibilitychange', onVisibilityChange);
      connection.stop();
      stream.current = null;
      if (queued) clearTimeout(queued);
      clearInterval(clock);
      clearInterval(refreshTimer);
    };
  }, [refresh, run]);

  const authenticate = async (password: string) => {
    if (authenticating) return;
    setAuthenticating(true);
    setAuthError(null);
    try {
      const login = await backendApi.login(password);
      if (!login.authenticated) throw new Error('The backend did not authenticate this session.');
      setAuth(false);
      setSwitchingAccess(false);
      stream.current?.restart();
      void run('Refreshing');
    } catch (error) {
      setAuthError(getErrorMessage(error));
    } finally {
      setAuthenticating(false);
    }
  };

  const signOut = () => void run('Signing out', async () => {
    await backendApi.logout();
    setData(null);
    setConnected(false);
    setSwitchingAccess(false);
    setAuth(true);
    stream.current?.restart();
    return 'Signed out.';
  });

  const summary = data?.summary;
  const health = data?.health;
  const signal = data?.signals[0];
  const pairs = [...new Set(data?.signals.map(({pair: asset}) => asset))].sort();
  const matchingSignals = data?.signals.filter((item) =>
    (!pair || item.pair === pair) && (!expiry || expiry === item.expiry_min)) ?? [];
  const featured = matchingSignals[0];
  const serverNow = health && data ? health.server_ts + now - data.loadedAt : now;
  const mode = health?.automatic_training_enabled
    ? 'AUTO TRAINING'
    : health ? health.paper_mode ? 'PAPER' : health.demo_only ? 'DEMO' : 'UNSUPPORTED MODE' : 'UNKNOWN';
  const nextScan = health?.next_slot.scan_start_ts;
  const nextEntry = health?.next_slot.entry_ts;
  const scanOpen = Boolean(
    connected && health?.ntp_ok && nextScan != null && nextEntry != null &&
    serverNow >= nextScan && serverNow < nextEntry
  );
  const timeframes = summary?.strategy.timeframes.map((size) => size + 'm').join(' · ');
  const automatic = summary?.automatic_training;
  const worker = automatic?.worker;
  const workerLabel = !connected ? 'Backend offline'
    : !health ? 'Connecting'
    : health.halted || summary?.risk.emergency_stopped ? 'Trading halted'
    : !automatic?.enabled ? 'Scheduler disabled'
    : !worker ? 'Worker status unavailable'
    : worker.status === 'running' ? worker.healthy ? 'Worker running' : 'Worker degraded'
    : 'Worker ' + worker.status;
  const workerHealthy = workerLabel === 'Worker running';
  const stale = Boolean(data && (!connected || refreshError || now - data.loadedAt > 40));
  const showOperatorControls = !READ_ONLY_PREVIEW && summary?.can_operate !== false;
  const actionDisabled = !!busy || !connected || stale;
  const connectionLabel = stale ? 'CACHED · STALE' : data
    ? streamStatus === 'live' ? 'LIVE · STREAM' : 'LIVE · POLLING'
    : 'CONNECTING';

  function renderPanel() {
    if (!data || !summary || !health) {
      return <Card title="Backend data"><span className="muted">{busy ?? 'Dashboard data is unavailable. Use Refresh to try again.'}</span></Card>;
    }
    const { counts, performance, risk } = summary;
    const deriv = data.deriv?.snapshot;
    const derivAge = deriv && data.deriv
      ? data.deriv.server_ts - deriv.heartbeat_ts + Math.max(0, now - data.deriv.loadedAt) : null;
    const derivStale = Boolean(data.deriv && derivAge !== null && derivAge > data.deriv.stale_after_seconds);
    const derivFeedUnavailable = !data.derivFeedAvailable || stale;

    switch (panel) {
      case 'Signals':
        return <>
        <Card title="Scheduled slot outcomes">
          {!data.slots ? <span className="muted">Slot history is unavailable on this backend.</span>
            : data.slots.length === 0 ? <span className="muted">No scheduled slots have been recorded.</span>
            : data.slots.map((slot) => (
              <div key={slot.slot_ts} className="delivery">
                <Detail label={timestamp(slot.slot_ts)} value={slot.status} />
                <span className="muted">{slot.reason}</span>
                {Object.entries(slot.rejection_counts ?? {}).map(([reason, count]) =>
                  <span key={reason} className="muted">{count} × {reason}</span>)}
              </div>
            ))}
        </Card>
        {matchingSignals.length ? matchingSignals.map((item) => (
          <Signal key={item.id} signal={item} now={serverNow} strategy={summary.strategy} />
        )) : <Card title="Signal history"><span className="muted">No recorded signals match these filters.</span></Card>}
        </>;
      case 'Trades':
        return <>
        <Card title="Deriv Demo settlements">
          {deriv && (derivStale || derivFeedUnavailable) && <p className="muted">Last received settlements · live updates unavailable</p>}
          {deriv?.settled_trades.length ? deriv.settled_trades.map((trade) => (
            <div className="delivery" key={trade.entry_ts}>
              <Detail label={`${trade.symbol} · ${trade.direction}`} value={trade.profit_cents > 0 ? 'Won' : trade.profit_cents < 0 ? 'Lost' : 'Break-even'} />
              <Detail label="Planned entry" value={timestamp(trade.entry_ts)} />
              <Detail label="Expiry" value={trade.expiry_seconds + ' seconds'} />
              <Detail label="Demo stake" value={money(trade.stake_cents / 100)} />
              <Detail label="Confirmed settlement P/L" value={money(trade.profit_cents / 100)} />
              <Detail label="Entry type" value={trade.source === 'test' ? 'One-off demo test' : 'Strategy'} />
            </div>
          )) : <span className="muted">{derivFeedUnavailable ? 'Deriv demo feed unavailable.'
            : deriv ? 'No confirmed Deriv demo settlements in the latest snapshot.' : 'Waiting for the first Deriv demo update.'}</span>}
        </Card>
        {data.trades.length ? data.trades.map((trade) => (
          <Card key={trade.signal + ':' + trade.level} title={(trade.pair ?? 'Unknown asset') + ' · ' + (trade.direction ?? 'N/A')}>
            <Detail label="Order category" value={trade.position_id ? 'Broker-confirmed demo order' : 'Reservation or unconfirmed submission'} />
            <Detail label="Execution status" value={trade.order_status} />
            <Detail label="Stake" value={money(trade.stake)} />
            <Detail label="Planned entry" value={timestamp(trade.entry_ts)} />
            <Detail label="Actual submission" value={trade.placed ? timestamp(Date.parse(trade.placed) / 1000) : 'N/A'} />
            <Detail label="Expiry" value={trade.expiry == null ? 'N/A' : trade.expiry + ' seconds'} />
            <Detail label="Broker reference" value={trade.position_id ?? 'N/A'} />
            <Detail label="Settlement" value={trade.order_status === 'SETTLED' && trade.position_id ? trade.result : 'Pending or unavailable'} />
            <Detail label="Settled P/L" value={money(trade.order_status === 'SETTLED' && trade.position_id ? trade.profit : null)} />
          </Card>
        )) : <Card title="IQ Option trade history"><span className="muted">No demo orders or reservations have been recorded. Paper signals appear in Signal history.</span></Card>}
        </>;
      case 'System': {
        const scanner = summary.signal_scanner;
        const derivPhase = deriv?.phase === 'scanning' ? 'Evaluating slot'
          : deriv?.phase === 'settlement' ? 'Checking settlement' : 'Waiting for next scheduled scan';
        return <>
        <Card title="Deriv Demo worker">
          <Detail label="Worker status" value={derivFeedUnavailable ? 'Feed unavailable' : !deriv
            ? 'Awaiting heartbeat' : derivStale ? 'Stale heartbeat' : 'Running · ' + derivPhase} />
          <Detail label="Account mode" value={deriv ? 'USD Demo' : 'Unverified'} />
          <Detail label="Last heartbeat" value={timestamp(deriv?.heartbeat_ts)} />
          <Detail label="Next planned entry" value={derivStale || derivFeedUnavailable ? 'Unavailable' : timestamp(deriv?.next_entry_ts)} />
          {deriv?.last_slot && <Detail label="Latest slot" value={deriv.last_slot.status.replaceAll('_', ' ')
            + ' · ' + timestamp(deriv.last_slot.entry_ts)} />}
          <Detail label="Emergency stop at last heartbeat" value={deriv ? deriv.emergency_stopped ? 'Active' : 'Clear' : 'Unavailable'} />
          <Detail label="Unresolved demo orders" value={deriv?.unresolved_orders ?? 'Unavailable'} />
        </Card>
        <Card title="System health">
          <Detail label="Backend" value={health.status === 'ok' ? 'Healthy' : 'Degraded'} />
          <Detail label="NTP clock" value={health.ntp_ok ? 'Synchronized' : health.ntp_error ?? 'Unsynchronized'} />
          <Detail label="Signal scanner" value={scanner?.status ?? 'Unavailable'} />
          <Detail label="Scanner market data" value={scanner?.market_data === 'verified' ? 'Verified by recent scan' : 'Stale or unverified'} />
          <Detail label="Last successful scan" value={timestamp(scanner?.last_successful_scan_ts)} />
          <Detail label="Last failed scan" value={timestamp(scanner?.last_failed_scan_ts)} />
          {scanner?.last_issue && <Detail label="Last scan issue" value={scanner.last_issue.reason} />}
          <Detail label="Signal-only Telegram" value={scanner?.telegram_delivery?.status ?? (scanner?.telegram_configured ? 'Configured; no delivery recorded' : 'Unavailable or unconfigured')} />
          <Detail label="Execution market check" value={summary.market_verified ? 'Verified' : 'Stale or unverified'} />
          <Detail label="Last successful market check" value={timestamp(summary.last_market_success_ts)} />
          <Detail label="Background workers" value={health.background_workers_enabled ? 'Enabled' : 'Disabled'} />
          <Detail label="Automatic TRAINING" value={automatic?.enabled ? 'Enabled' : 'Disabled'} />
          <Detail label="Execution worker" value={worker ? `${worker.status} · ${worker.phase}` : 'Unavailable'} />
          <Detail label="Trading state" value={workerLabel} />
          <Detail label="Last successful worker tick" value={timestamp(worker?.last_successful_tick_ts)} />
          <Detail label="Training balance verification" value={summary.training_verified ? 'Fresh' : 'Stale or unverified'} />
          <Detail label="Verified account type" value={summary.account_type ?? 'Unverified'} />
          <Detail label="Last training balance check" value={timestamp(summary.last_training_check_ts)} />
          <Detail label="Strategy" value={summary.strategy.name} />
          <Detail label="Latest EMA 9/21 check" value={summary.latest_ema_check
            ? summary.latest_ema_check.pair + (summary.latest_ema_check.passed ? ' confirmed' : ' rejected')
            : 'No evaluation recorded'} />
          <Detail label="Timeframes" value={timeframes} />
          <Detail label="Next scan opens" value={timestamp(nextScan)} />
          <Detail label="Next planned entry" value={timestamp(nextEntry)} />
        </Card>
        </>;
      }
      case 'Risk':
        return <>
        {summary.execution_policy && <Card title="Trading settings">
          {!showOperatorControls && <span className="muted">Editing requires operator access.</span>}
          {([
            {key: 'stake', label: 'Base stake', value: summary.execution_policy.stake, max: automatic?.max_order_stake ?? 10},
            {key: 'daily_profit_target', label: 'Daily profit target', value: summary.execution_policy.target, max: 1000000},
          ] satisfies {key: ExecutionSetting; label: string; value: number; max: number}[]).map(({key, label, value, max}) =>
            <form className="tradingSetting" key={key} onSubmit={(event) => {
              event.preventDefault();
              const form = event.currentTarget;
              const amount = Number(new FormData(form).get('amount'));
              void run('Saving ' + label.toLowerCase(), async () => {
                const saved = await backendApi.saveExecutionSetting(key, amount);
                form.reset();
                return label + ' saved at ' + money(saved.amount) + '.';
              });
            }}>
              <label htmlFor={key}>{label} (USD)</label>
              <span className="muted">Current {money(value)}</span>
              {showOperatorControls && <div className="actions">
                <input id={key} name="amount" type="number" min="0.01" max={max} step="0.01"
                  placeholder={value.toFixed(2)} required disabled={actionDisabled} />
                <button className="button buttonText" type="submit" disabled={actionDisabled}>
                  Save {label.toLowerCase()}
                </button>
              </div>}
            </form>
          )}
          <Detail label="Maximum stake per TRAINING order" value={money(automatic?.max_order_stake)} />
          <Detail label="Session limits" value={automatic ? money(automatic.max_stake) + ' / ' + automatic.max_orders + ' orders' : 'Unavailable'} />
        </Card>}
        <Card title="Risk & execution">
          <Detail label="Mode" value={mode} />
          <Detail label="Automatic TRAINING execution" value={automatic?.enabled ? 'Enabled' : 'Disabled'} />
          {!automatic?.enabled && <Detail label="One-shot demo execution" value={risk.demo_test_enabled ? 'Enabled' : 'Disabled'} />}
          <Detail label="Emergency stop" value={risk.emergency_stopped ? 'Active' : 'Inactive'} />
          {summary.execution_policy && <>
            <Detail label="Execution windows" value="09:00–10:00 and 15:00–16:00 WAT" />
            <Detail label="Active execution window" value={summary.execution_policy.active?.name ?? 'Closed'} />
            <Detail label="Next execution window" value={timestamp(summary.execution_policy.next.start_ts)} />
            <Detail label="Daily profit target" value={money(summary.execution_policy.target)} />
            <Detail label="Realised daily profit" value={summary.execution_policy.profit_complete ? money(summary.execution_policy.realised_profit) : 'Incomplete settlements'} />
            <Detail label="Daily profit protection" value={summary.execution_policy.target_reached ? 'DAILY PROFIT TARGET REACHED' : 'Active'} />
            <Detail label="Operator pause" value={summary.execution_policy.paused ? 'Active' : 'Inactive'} />
            <Detail label="Configured stake" value={money(summary.execution_policy.stake)} />
          </>}
          {showOperatorControls && automatic?.enabled && !risk.emergency_stopped && (
            <div className="actions">
              <Action label={confirmStop ? 'Confirm stop' : 'Stop automatic training'} disabled={!!busy || !connected}
                onPress={() => {
                  if (!confirmStop) {
                    setConfirmStop(true);
                    return;
                  }
                  setConfirmStop(false);
                  void run('Stopping automatic training', async () => {
                    const result = await backendApi.stopAutomaticTraining();
                    if (!result.emergency_stopped) throw new Error('The backend did not confirm the stop.');
                    return 'Emergency stop is active.';
                  });
                }} />
              {confirmStop && <Action label="Cancel" onPress={() => setConfirmStop(false)} />}
            </div>
          )}
          {showOperatorControls && risk.emergency_stopped && (
            <div className="actions">
              <Action label={confirmClear ? 'Confirm clearing emergency stop' : 'Review clearing emergency stop'}
                disabled={actionDisabled} onPress={() => {
                  if (!confirmClear) { setConfirmClear(true); return; }
                  setConfirmClear(false);
                  void run('Clearing emergency stop', async () => {
                    const result = await backendApi.clearAutomaticTrainingStop();
                    if (result.emergency_stopped !== false) throw new Error('The backend did not confirm the clear.');
                    return 'Emergency stop cleared. Any separate pause stays in effect.';
                  });
                }} />
              {confirmClear && <Action label="Cancel" onPress={() => setConfirmClear(false)} />}
            </div>
          )}
          <Detail label="Pause" value={risk.paused ? 'Active' : 'Inactive'} />
          {automatic?.enabled ? <>
            <Detail label="Training session" value={automatic.session?.name ?? 'Between sessions'} />
            <Detail label="Confirmed orders / session target" value={(automatic.session?.confirmed_orders ?? 'N/A') + ' / ' + automatic.target} />
            {automatic.session && <>
              <Detail label="Session settled wins / losses" value={automatic.session.wins + ' / ' + automatic.session.losses} />
              <Detail label="Session settled P/L" value={money(automatic.session.settled_profit_loss)} />
            </>}
            <Detail label="Reserved order slots / ceiling" value={(automatic.session?.reservations ?? 'N/A') + ' / ' + automatic.max_orders} />
            <Detail label="Reserved stake / session ceiling" value={money(automatic.session?.reserved_stake) + ' / ' + money(automatic.max_stake)} />
          </> : <>
            <Detail label="Demo order allowance" value={risk.trades_used + ' / ' + risk.max_trades} />
            <Detail label="Reserved / cumulative cap" value={money(risk.stake_reserved) + ' / ' + money(risk.max_total_stake)} />
          </>}
          <Detail label="Current stake exposure" value={money(counts.stake_exposure)} />
          <Detail label="Next planned stake" value={money(risk.next_order_stake)} />
          <Detail label="Daily risk used / budget" value={risk.daily_risk
            ? money(risk.daily_risk.realized_loss + risk.daily_risk.reserved) + ' / ' + money(risk.daily_risk.budget)
            : 'N/A · verify training account'} />
          {!automatic?.enabled && <Detail label="Daily risk available" value={risk.daily_risk_available ? 'Yes' : 'No or unverified'} />}
          {!automatic?.enabled && risk.blockers.map((blocker) => <span key={blocker} className="muted">{blocker}</span>)}
        </Card></>;
      case 'Telegram': {
        const configuration = data.telegram.configuration;
        const configured = Object.values(configuration).every(Boolean);
        return <>
          <Card title="Client Telegram reports">
            <Detail label="Bot configured" value={configuration.bot_configured ? 'Yes' : 'No'} />
            <Detail label="Client and owner destinations" value={configuration.destinations_distinct ? 'Configured separately' : 'Missing or identical'} />
            {!showOperatorControls ? <span className="muted">Delivery controls require operator access.</span> : report ? (
              <>
                <span className="muted">Send this {report.kind} report to the configured client chat?</span>
                <div className="actions">
                  <Action label="Confirm send" disabled={busy !== null || !connected} onPress={() => {
                    const selected = report;
                    setReport(null);
                    void run('Sending Telegram report', async () => {
                      const result = await backendApi.sendReport(selected.kind, selected.id);
                      return 'Telegram confirmed message ' + result.message_id + '.';
                    });
                  }} />
                  <Action label="Cancel" onPress={() => setReport(null)} />
                </div>
              </>
            ) : (
              <div className="actions">
                <Action label="Send system report" disabled={!configured || !!busy || !connected}
                  onPress={() => setReport({kind: 'system'})} />
                <Action label="Send latest recorded signal" disabled={!configured || !signal || !!busy || !connected}
                  onPress={() => setReport(signal ? {kind: 'signal', id: signal.id} : null)} />
              </div>
            )}
          </Card>
          <Card title="Delivery history">
            {data.telegram.deliveries.length === 0 && <span className="muted">No delivery attempts recorded.</span>}
            {data.telegram.deliveries.map((delivery) => (
              <div key={delivery.report_key} className="delivery">
                <Detail label={delivery.kind.replace('_', ' ')} value={delivery.status + ' · ' + timestamp(delivery.updated_ts)} />
                <Detail label="Attempts / message ID" value={delivery.attempts + ' / ' + (delivery.message_id ?? 'N/A')} />
                {delivery.error && <span className="muted">{delivery.error}</span>}
                {showOperatorControls && delivery.status === 'FAILED' && (
                  delivery.kind === 'signal' || (delivery.kind === 'system' && delivery.report_key === 'system:' + timestamp(serverNow).slice(0, 10))
                ) && (
                  <Action label="Review retry" disabled={!!busy || !connected} onPress={() => setReport(
                    delivery.kind === 'signal'
                      ? {kind: 'signal', id: delivery.report_key.slice('signal:'.length)}
                      : {kind: 'system'}
                  )} />
                )}
              </div>
            ))}
          </Card>
        </>;
      }
      default: {
        const sell = featured?.direction === 'SELL';
        const accent = sell ? COLORS.putRed : COLORS.neonGreen;
        const passes = (check: string) => featured ? featured.checks?.[check] === true ? 'Passed'
          : featured.checks?.[check] === false ? 'Failed' : 'Unavailable' : 'Unavailable';
        const rate = performance.win_rate == null ? '—' : performance.win_rate.toFixed(1) + '%';
        const periods = summary.performance_periods;
        return <>
          <div className={["board", "boardWide"].filter(Boolean).join(" ")}>
            <div className="mainColumn">
              <div className={["board", "boardWide"].filter(Boolean).join(" ")}>
                <div className="featureColumn">
                  <div data-direction={sell ? 'sell' : 'buy'}
                    className="hero" style={{borderColor: featured ? accent : COLORS.borderSubtle}}>
                    <div className="heroBadge" style={{borderColor: featured ? accent : COLORS.borderMedium}}>
                      <Icon name={featured ? sell ? 'arrow-down' : 'arrow-up' : 'activity'}
                        color={featured ? accent : COLORS.textMuted} size={30} />
                      <span className="heroDirection" style={{color: featured ? accent : COLORS.textMuted}}>
                        {featured ? sell ? 'PUT' : 'CALL' : '—'}
                      </span>
                    </div>
                    <div className="heroDetails">
                      <span className="eyebrow">LATEST RECORDED SIGNAL</span>
                      <span className="heroPair">{featured?.pair ?? 'No matching signal'}</span>
                      {featured && <>
                        <span className="muted">{signalValidity(featured, serverNow)}</span>
                        <Detail label="Planned entry" value={clock(featured.entry_ts) + ' WAT'} />
                        <Detail label="Expiry / mode" value={featured.expiry_min + ' min · ' + (featured.signal_only ? 'SIGNAL ONLY' : featured.paper ? 'PAPER' : 'TRAINING')} />
                      </>}
                    </div>
                  </div>
                </div>
                <div className="checkColumn">
                  <Card title="Market analysis">
                    <Detail label="Market data" value={summary.market_verified ? 'Verified' : 'Unverified'} />
                    <Detail label="Training account" value={summary.training_verified ? 'Verified' : 'Unverified'} />
                    <Detail label="Confluence votes" value={featured?.quality
                      ? featured.quality.agree + ' for / ' + featured.quality.against + ' against' : 'Unavailable'} />
                    <Detail label="Strategy timeframes" value={timeframes} />
                  </Card>
                </div>
              </div>
              <div className={["board", "boardWide"].filter(Boolean).join(" ")}>
                <div className="featureColumn">
                  <Card title={featured ? '1-minute candles · ' + featured.pair : '1-minute candles'}>
                    <CandleChart signal={featured} />
                  </Card>
                </div>
                <div className="checkColumn">
                  <Card title="Technical checks">
                    <Detail label="Last 1-minute candle" value={passes('last_1m_candle')} />
                    <Detail label="5-minute trend" value={passes('m5_trend')} />
                    <Detail label="15-minute trend" value={passes('m15_trend')} />
                    <Detail label="Next scan opens" value={nextScan != null ? clock(nextScan) + ' WAT' : 'Unavailable'} />
                  </Card>
                </div>
              </div>
            </div>
            <div className={["sideColumn", "sideColumnWide"].filter(Boolean).join(" ")}>
              <Card title="Recent signals">
                {matchingSignals.slice(0, 5).map((item) => <div key={item.id} className="signalRow">
                  <span className="signalAsset">{item.pair}</span>
                  <span className={["signalTag", item.direction === 'BUY' ? "good" : "bad"].filter(Boolean).join(" ")}>
                    {item.direction === 'BUY' ? 'CALL' : 'PUT'}
                  </span>
                  <span className="muted">{clock(item.slot_ts)}</span>
                </div>)}
                {!matchingSignals.length && <span className="muted">No matching signals</span>}
                <Action label="Signal history" onPress={() => openPanel('Signals')} />
              </Card>
              <Card title="Performance summary">
                <Detail label="Today · settled P/L" value={money(periods?.today)} />
                <Detail label="Last 7 days" value={money(periods?.last_7_days)} />
                <Detail label="Last 30 days" value={money(periods?.last_30_days)} />
                <Detail label="Open or unresolved" value={performance.unresolved_trades} />
                <Detail label={`Wins / losses · ${performance.days} days`}
                  value={performance.wins + ' / ' + performance.losses} />
              </Card>
            </div>
          </div>
          <div className="metricRow">
            {([
              ['Verified open assets', summary.open_assets ?? '—'],
              ['Settled win rate', rate],
              ['Confirmed trades · ' + performance.days + ' days', performance.trade_count],
              ['Today’s settled P/L', money(periods?.today)],
              ['Per-order cap', money(automatic?.max_order_stake)],
            ] as const).map(([label, value]) => (
              <div key={label} className="metric"><span className="label">{label}</span>
                <span className="metricValue">{value}</span></div>
            ))}
          </div>
          <div className="statusBar">
            <span className="muted">{connectionLabel} · Last refresh {clock(data.loadedAt)} WAT</span>
            <span className="muted">Stake exposure {money(counts.stake_exposure)}</span>
          </div>
        </>;
      }
    }
  }

  return (
    <div className="safe">
      <div className="root">
        <header className="header">
          <BrandLogo />
          <div className="brandStack">
            <span className="brand">WEALTH <span className="good">AI SYSTEM</span></span>
            <span className="muted">IQ Option signal terminal</span>
          </div>
          <div className="workerBadge">
            <div className="workerDot" style={{backgroundColor: workerHealthy ? COLORS.neonGreen : COLORS.warningGold}} />
            <div className="workerDetails"><span className="buttonText">{workerLabel}</span>
              <span className="muted">{mode} · {health?.session ?? 'Between sessions'} · {connectionLabel}</span></div>
          </div>
        </header>
        <div className={["workspace", "workspaceWide"].filter(Boolean).join(" ")}>
          <nav className="navigation rail" aria-label="Dashboard sections">
            {PANELS.map((item, index) => (
              <a key={item} href={PANEL_HASHES[item]} aria-current={item === panel ? "page" : undefined} className={["tab", "railTab", item === panel && "selectedTab"].filter(Boolean).join(" ")}>
                <Icon name={NAV_ICONS[index]} color={COLORS.textPrimary} size={18} />
                <span className="buttonText">{item === 'Overview' ? 'Dashboard' : item}</span>
              </a>
            ))}
          </nav>
          <main className="scroll content wide" id="dashboard-content">
            <div className="toolbar">
              {(panel === 'Overview' || panel === 'Signals') && <>
                <Action label={pair ? `Pair · ${pair} ▾` : 'All pairs ▾'} onPress={() => setFilterMenu(filterMenu === 'pair' ? null : 'pair')} />
                <Action label={expiry ? `Expiry · ${expiry} min ▾` : 'All expiries ▾'} onPress={() => setFilterMenu(filterMenu === 'expiry' ? null : 'expiry')} />
              </>}
              <div className="serverClock"><Icon name="clock" size={16} color={COLORS.brandCyan} />
                <span className="buttonText">{health?.ntp_ok && connected ? clock(serverNow) + ' WAT' : 'Clock unverified'}</span>
              </div>
              <Action label="Refresh" disabled={!!busy} onPress={() => void run('Refreshing')} />
              {summary?.auth_required && <>
                <Action label="Switch access" onPress={() => { setAuthError(null); setSwitchingAccess(true); setAuth(true); }} />
                <Action label="Sign out" disabled={!!busy} onPress={signOut} />
              </>}
            </div>
            {filterMenu === 'pair' && <div className="actions">
              <Action label="All pairs" onPress={() => { setPair(null); setFilterMenu(null); }} />
              {pairs.map((asset) => <Action key={asset} label={asset} onPress={() => { setPair(asset); setFilterMenu(null); }} />)}
            </div>}
            {filterMenu === 'expiry' && <div className="actions">
              {[null, 1, 2].map((value) => <Action key={value ?? 'any'} label={value == null ? 'All expiries' : value + ' min'}
                onPress={() => { setExpiry(value); setFilterMenu(null); }} />)}
            </div>}
          {showOperatorControls && panel === 'System' && <div className="actions">
            <Action label="Verify broker and training account" disabled={!!busy || !connected}
              onPress={() => void run('Verifying broker', async () => {
                const response = await backendApi.verifyBroker();
                if (!response.market_data.ok) throw new Error(response.market_data.errors.join(' ') || 'Market check failed.');
                if (!response.training_balance_verified) throw new Error(response.account_error ?? 'Training account could not be verified.');
                return 'Broker, closed candles and training account verified.';
              })} />
            {summary?.manual_scan_available && <Action label="Run strategy scan" disabled={!!busy || !scanOpen}
              onPress={() => void run('Scanning genuine market data', async () => {
                const result = await backendApi.scan();
                if (result.signal) openPanel('Signals');
                return result.message;
              })} />}
          </div>}
          {busy && <span className="muted" aria-live="polite">{busy}…</span>}
          {notice && <span className="good" aria-live="polite">{notice}</span>}
          {failure && <span className="bad" role="alert">{failure}{data ? ' Showing the last loaded data.' : ''}</span>}
          {panel !== 'Overview' && <h1 className="heading">{panel}</h1>}
          {renderPanel()}
          </main>
        </div>
        <AuthPromptModal visible={auth} authenticating={authenticating} error={authError}
          onSubmit={(password) => { void authenticate(password); }}
          onDismiss={switchingAccess ? () => { setSwitchingAccess(false); setAuth(false); } : undefined} />
      </div>
    </div>
  );
};

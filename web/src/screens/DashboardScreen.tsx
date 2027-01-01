import { useCallback, useEffect, useRef, useState, type PropsWithChildren, type ReactNode } from 'react';
import { AuthPromptModal } from '../components/common/AuthPromptModal';
import { BrandLogo } from '../components/common/BrandLogo';
import { Icon } from '../components/common/Icon';
import { APP_CONFIG } from '../config/env';
import { backendApi, getErrorMessage, isUnauthorizedError } from '../services/trading/backendApi';
import type { DerivDemoStatus, DerivSlot, DerivTelegramStatus } from '../services/trading/backendApi';
import { COLORS } from '../theme/colors';

const PANELS = [
  { label: 'Dashboard', hash: '#dashboard', icon: 'grid' },
  { label: 'Activity', hash: '#signals', icon: 'activity' },
  { label: 'Trades', hash: '#trades', icon: 'list' },
  { label: 'System', hash: '#system', icon: 'server' },
  { label: 'Risk', hash: '#risk', icon: 'shield' },
  { label: 'Telegram', hash: '#telegram', icon: 'send' },
] as const;

const markets: Record<string, string> = { R_10: 'Volatility 10', R_25: 'Volatility 25', R_50: 'Volatility 50' };

function panelFromLocation() {
  return PANELS.find((item) => item.hash === window.location.hash) ?? PANELS[0];
}

function timestamp(value?: number | null) {
  if (typeof value !== 'number' || !Number.isFinite(value)) return 'Unavailable';
  const date = new Date((value + 3600) * 1000);
  return Number.isNaN(date.getTime()) ? 'Unavailable' : date.toISOString().slice(0, 19).replace('T', ' ') + ' WAT';
}

function money(cents: number) {
  return new Intl.NumberFormat('en-US', { style: 'currency', currency: 'USD' }).format(cents / 100);
}

function Card({ title, children }: PropsWithChildren<{ title: string }>) {
  return <section className="card"><h2 className="cardTitle">{title}</h2>{children}</section>;
}

function Detail({ label, value }: { label: string; value: ReactNode }) {
  return <div className="detail"><span className="label">{label}</span><span className="value">{value}</span></div>;
}

function Action({ label, onClick, disabled }: { label: string; onClick: () => void; disabled?: boolean }) {
  return <button type="button" className="button buttonText" onClick={onClick} disabled={disabled}>{label}</button>;
}

function Slot({ slot }: { slot: DerivSlot }) {
  return <div className="delivery">
    <Detail label={timestamp(slot.entry_ts)} value={slot.status.replaceAll('_', ' ')} />
    {slot.symbol && <Detail label="Candidate" value={[markets[slot.symbol] ?? slot.symbol, slot.direction].filter(Boolean).join(' · ')} />}
    {slot.source === 'test' && <Detail label="Entry type" value="One-off demo test" />}
  </div>;
}

export function DashboardScreen() {
  const [panel, setPanel] = useState(panelFromLocation);
  const [feed, setFeed] = useState<{ data: DerivDemoStatus; receivedAt: number } | null>(null);
  const [telegram, setTelegram] = useState<DerivTelegramStatus | null>(null);
  const [failure, setFailure] = useState<string | null>(null);
  const [auth, setAuth] = useState<'required' | 'switch' | null>(null);
  const [authError, setAuthError] = useState<string | null>(null);
  const [authenticating, setAuthenticating] = useState(false);
  const [confirmReport, setConfirmReport] = useState<number | null>(null);
  const [delivery, setDelivery] = useState<{ pending: boolean; message: string | null }>({pending: false, message: null});
  const [now, setNow] = useState(() => Date.now() / 1000);
  const activeRequest = useRef<AbortController | null>(null);

  const refresh = useCallback(async () => {
    if (activeRequest.current) return;
    const controller = new AbortController();
    activeRequest.current = controller;
    try {
      const data = await backendApi.getDerivStatus(controller.signal);
      if (controller.signal.aborted) return;
      const receivedAt = Date.now() / 1000;
      setFeed({ data, receivedAt });
      setNow(receivedAt);
      setFailure(null);
      const reporting = await backendApi.getDerivTelegramStatus(controller.signal).catch(() => null);
      if (!controller.signal.aborted) setTelegram(reporting);
    } catch (error) {
      if (controller.signal.aborted) return;
      if (isUnauthorizedError(error)) {
        setFeed(null);
        setTelegram(null);
        setConfirmReport(null);
        setAuth('required');
      } else {
        setFailure(getErrorMessage(error));
      }
    } finally {
      if (activeRequest.current === controller) activeRequest.current = null;
    }
  }, []);

  useEffect(() => {
    const onNavigation = () => { setPanel(panelFromLocation()); setConfirmReport(null); };
    const onVisibility = () => { if (document.visibilityState === 'visible') void refresh(); };
    window.addEventListener('hashchange', onNavigation);
    document.addEventListener('visibilitychange', onVisibility);
    const polling = window.setInterval(onVisibility, 15000);
    const clock = window.setInterval(() => setNow(Date.now() / 1000), 1000);
    void refresh();
    return () => {
      window.removeEventListener('hashchange', onNavigation);
      document.removeEventListener('visibilitychange', onVisibility);
      clearInterval(polling);
      clearInterval(clock);
      activeRequest.current?.abort();
      activeRequest.current = null;
    };
  }, [refresh]);

  async function authenticate(password: string) {
    setAuthenticating(true);
    setAuthError(null);
    try {
      const login = await backendApi.login(password);
      if (!login.authenticated) throw new Error('The dashboard did not authenticate this session.');
      activeRequest.current?.abort();
      activeRequest.current = null;
      setAuth(null);
      await refresh();
    } catch (error) {
      setAuthError(getErrorMessage(error));
    } finally {
      setAuthenticating(false);
    }
  }

  async function signOut() {
    try {
      await backendApi.logout();
      activeRequest.current?.abort();
      activeRequest.current = null;
      setFeed(null);
      setTelegram(null);
      setConfirmReport(null);
      setDelivery({ pending: false, message: null });
      setAuth('required');
    } catch (error) {
      setFailure(getErrorMessage(error));
    }
  }

  async function sendReport(session: number) {
    setDelivery({pending: true, message: null});
    setConfirmReport(null);
    try {
      const sent = await backendApi.sendDerivTelegramReport(session);
      setDelivery({pending: false, message: 'Delivered · Telegram message ' + sent.message_id});
      await refresh();
    } catch (error) {
      setDelivery({pending: false, message: getErrorMessage(error)});
      await refresh();
    }
  }

  const demo = feed?.data.snapshot;
  const age = feed && demo ? feed.data.server_ts - demo.heartbeat_ts + Math.max(0, now - feed.receivedAt) : null;
  const fresh = Boolean(feed && demo && !failure && age !== null && age <= feed.data.stale_after_seconds);
  const phase = demo?.phase === 'scanning' ? 'Evaluating market' : demo?.phase === 'settlement'
    ? 'Checking settlement' : 'Waiting for next scheduled scan';
  const worker = failure ? 'Feed unavailable' : !demo ? 'Awaiting heartbeat' : fresh ? 'Running · ' + phase : 'Stale heartbeat';
  const slots = demo?.recent_slots ?? (demo?.last_slot ? [demo.last_slot] : []);
  const strategyTrades = demo?.settled_trades.filter((trade) => trade.source === 'strategy') ?? [];
  const strategyNet = strategyTrades.reduce((total, trade) => total + trade.profit_cents, 0);

  function renderPanel() {
    if (panel.label === 'Telegram') return <Card title="Deriv Demo Telegram reports">
      <Detail label="Client destination" value={telegram?.configured ? 'Configured' : 'Unavailable'} />
      <Detail label="Scheduled reports" value={telegram?.automatic ? 'Enabled' : 'Disabled'} />
      {telegram?.preview && <>
        <h3 className="label">Latest session report preview</h3>
        <pre className="reportPreview">{telegram.preview.text}</pre>
        {telegram.can_send && !APP_CONFIG.readOnlyPreview && (
          confirmReport === telegram.preview.session_start_ts
            ? <div className="actions">
                <Action label="Confirm send to client" disabled={!fresh || delivery.pending}
                  onClick={() => { if (confirmReport !== null) void sendReport(confirmReport); }} />
                <Action label="Cancel" onClick={() => setConfirmReport(null)} />
              </div>
            : <Action label="Send session report" disabled={!fresh || delivery.pending}
                onClick={() => setConfirmReport(telegram.preview?.session_start_ts ?? null)} />
        )}
      </>}
      {delivery.message && <p role="status">{delivery.message}</p>}
      {telegram?.deliveries.map((item) => <div key={item.updated_ts + '-' + item.message_id} className="delivery">
        <Detail label={timestamp(item.updated_ts)} value={item.status} />
        {item.message_id !== null && <Detail label="Message ID" value={item.message_id} />}
      </div>)}
    </Card>;

    if (!demo) return <Card title="Deriv Demo"><p className="muted">Waiting for the first worker snapshot.</p></Card>;

    switch (panel.label) {
      case 'Dashboard':
        return <div className="board boardWide">
          <div className="mainColumn">
            <Card title="Deriv Demo">
              <Detail label="Worker" value={worker} />
              <Detail label="Next planned entry" value={fresh ? timestamp(demo.next_entry_ts) : 'Unavailable'} />
              <Detail label="Unresolved orders" value={demo.unresolved_orders} />
            </Card>
            <Card title="Recent strategy settlements">
              <Detail label="Settled demo trades" value={strategyTrades.length} />
              <Detail label="Wins / losses" value={strategyTrades.filter((trade) => trade.profit_cents > 0).length + ' / ' +
                strategyTrades.filter((trade) => trade.profit_cents < 0).length} />
              <Detail label="Confirmed P/L" value={strategyTrades.length ? money(strategyNet) : 'Awaiting strategy settlements'} />
            </Card>
          </div>
          <div className="sideColumn sideColumnWide">
            <Card title="Latest scheduled slot">
              {demo.last_slot ? <Slot slot={demo.last_slot} /> : <p className="muted">No scheduled slots recorded.</p>}
            </Card>
          </div>
        </div>;
      case 'Activity':
        return <Card title="Deriv scheduled activity">
          {slots.length ? slots.map((slot) => <Slot key={slot.entry_ts + slot.source} slot={slot} />)
            : <p className="muted">No scheduled slots recorded.</p>}
        </Card>;
      case 'Trades':
        return <Card title="Deriv Demo settlements">
          {demo.settled_trades.length ? demo.settled_trades.map((trade) => (
            <div className="delivery" key={trade.entry_ts}>
              <Detail label={(markets[trade.symbol] ?? trade.symbol) + ' · ' + trade.direction}
                value={trade.profit_cents > 0 ? 'Won' : trade.profit_cents < 0 ? 'Lost' : 'Break-even'} />
              <Detail label="Planned entry" value={timestamp(trade.entry_ts)} />
              <Detail label="Expiry" value={trade.expiry_seconds + ' seconds'} />
              <Detail label="Demo stake" value={money(trade.stake_cents)} />
              <Detail label="Confirmed settlement P/L" value={money(trade.profit_cents)} />
              <Detail label="Entry type" value={trade.source === 'test' ? 'One-off demo test' : 'Strategy'} />
            </div>
          )) : <p className="muted">No confirmed Deriv demo settlements recorded.</p>}
        </Card>;
      case 'System':
        return <Card title="Deriv Demo worker">
          <Detail label="Worker status" value={worker} />
          <Detail label="Account mode" value="USD Demo" />
          <Detail label="Last heartbeat" value={timestamp(demo.heartbeat_ts)} />
          <Detail label="Next planned entry" value={fresh ? timestamp(demo.next_entry_ts) : 'Unavailable'} />
          <Detail label="Unresolved orders" value={demo.unresolved_orders} />
        </Card>;
      case 'Risk':
        return <Card title="Deriv Demo risk settings">
          <Detail label="Emergency stop at last heartbeat" value={demo.emergency_stopped ? 'Active' : 'Clear'} />
          <Detail label="Unresolved orders" value={demo.unresolved_orders} />
          {demo.risk ? <>
            <Detail label="Current stake" value={money(demo.risk.stake_cents)} />
            <Detail label="Current expiry" value={demo.risk.expiry_seconds + ' seconds'} />
            <Detail label="Order limit" value={money(demo.risk.max_order_stake_cents)} />
            <Detail label="Session stake limit" value={money(demo.risk.max_session_stake_cents)} />
            <Detail label="Session order ceiling" value={demo.risk.max_session_orders} />
            <Detail label="Daily profit stop" value={money(demo.risk.daily_target_cents)} />
            <Detail label="Entry windows" value={demo.risk.window_start_hours.map((hour) =>
              String(hour).padStart(2, '0') + ':00–' + String(hour + 1).padStart(2, '0') + ':00').join(' · ') + ' WAT'} />
          </> : <p className="muted">Waiting for the worker to report its limits.</p>}
        </Card>;
    }
  }

  return <div className="safe"><div className="root">
    <header className="header">
      <BrandLogo />
      <div className="brandStack">
        <span className="brand">WEALTH <span className="good">AI SYSTEM</span></span>
        <span className="muted">Deriv Demo terminal</span>
      </div>
      <div className="workerBadge">
        <div className="workerDot" style={{backgroundColor: fresh ? COLORS.neonGreen : COLORS.warningGold}} />
        <div className="workerDetails"><span className="buttonText">{worker}</span><span className="muted">USD Demo</span></div>
      </div>
    </header>
    <div className="workspace workspaceWide">
      <nav className="navigation rail" aria-label="Dashboard sections">
        {PANELS.map((item) => <a key={item.hash} href={item.hash} aria-current={item === panel ? 'page' : undefined}
          className={'tab railTab' + (item === panel ? ' selectedTab' : '')}>
          <Icon name={item.icon} color={COLORS.textPrimary} size={18} />
          <span className="buttonText">{item.label}</span>
        </a>)}
      </nav>
      <main className="scroll content wide" id="dashboard-content">
        <div className="toolbar">
          <div className="serverClock"><Icon name="clock" size={16} color={COLORS.brandCyan} />
            <span className="buttonText">{timestamp(feed ? feed.data.server_ts + Math.max(0, now - feed.receivedAt) : null)}</span>
          </div>
          <Action label="Refresh" onClick={() => void refresh()} />
          {feed && <><Action label="Switch access" onClick={() => { setAuthError(null); setAuth('switch'); }} />
            <Action label="Sign out" onClick={() => void signOut()} /></>}
        </div>
        <h1 className="heading">{panel.label}</h1>
        {failure && <p className="bad" role="alert">{failure}</p>}
        {demo && !fresh && <p className="muted">Showing the last received data.</p>}
        {renderPanel()}
      </main>
    </div>
    <AuthPromptModal visible={auth !== null} authenticating={authenticating} error={authError}
      onSubmit={(password) => void authenticate(password)} onDismiss={auth === 'switch' ? () => setAuth(null) : undefined} />
  </div></div>;
}

# Wealth AI controlled TRAINING deployment

## Host and access

- Provision one persistent Linux host with local SSD storage for SQLite and
  monitored time synchronization. Use one supervised `wealth-ai.service` and
  one non-login `wealth-ai` service account. Install the Python dependencies
  in `/opt/wealth-ai/backend/.venv`. Make the source and virtual environment
  read-only to the service account.
- Create `/etc/wealth-ai/backend.env` from `backend.env.example` with root-only
  permissions. Set distinct high-entropy viewer and operator passwords,
  a persistent independent signing secret of at least 32 bytes, the configured
  IQ Option TRAINING balance and broker credentials, and the verified client
  Telegram configuration. Keep the server env and database backups out of the
  browser build, build uploads, and logs. Share viewer and operator
  credentials separately through the approved credential channel. Rotate the
  signing secret during credential revocation to invalidate outstanding sessions.
- Verify the absolute existing SQLite path, usually
  `/var/lib/wealth-ai/own.db`. Precreate
  `/opt/wealth-ai/backend/wealth_ai.lock` as a regular file owned by the
  service account. For a same-host handoff from another checkout, configure
  `WEALTH_AI_LEGACY_LOCK_PATH` for the actual old lock and make it accessible
  to the new service. Never replace lock files while they may be held.
- Configure Caddy with the production API hostname via
  `WEALTH_AI_API_DOMAIN`. Validate the Caddyfile before starting it. Confirm
  trusted HTTPS and firewall rules from the client network. Keep port 8099
  loopback-only and deny inbound access to it. Restrict administrative access
  to the host. Use a private client network or gateway policy as appropriate.
  Keep Caddy's admin interface local. The HTTPS route allowlist excludes the
  legacy one-shot execution and manual scan endpoints.
- Build the browser app with `npm ci` and `npm run build` in `web/`. Deploy
  only the generated `web/dist` files to `/var/www/wealth-ai`. The Caddy
  template serves the browser and forwards `/api/*` on the same HTTPS origin.
- Viewers can read the dashboard, signals, order history, and delivery records.
  The distinct operator login authorizes state changes. The audit identifies
  the operator role under this password-based setup. Per-person identity
  and centralized revocation would require a managed identity provider.

## Client access checklist

1. Point the approved domain or subdomain at the new host. Deploy the contents
   of `web/dist`, configure the Caddy hostname, and add that hostname to the
   backend's `DASHBOARD_ALLOWED_ORIGINS` as an HTTPS origin. Keep the private
   FastAPI port restricted to loopback.
2. From outside the host, open the HTTPS URL on a desktop and a phone. Sign
   in with the viewer account and check Dashboard, Signals, Trades, System,
   Risk and Telegram against API records. Verify that direct section links,
   refresh, live updates, sign-out and a separate operator login work.
3. Confirm viewer access cannot change state and that the approved operator
   controls are available. Manual scanning is reserved for the local
   development profile with automatic scheduling off. The hosted dashboard
   observes scheduled scans through their recorded outcomes.
4. Share the verified HTTPS URL and provide the viewer login separately.
   Browser access can be commissioned with execution stopped. Validate worker
   health and Telegram delivery separately during the approved TRAINING handover.

## Handover checklist

1. On a separate consistent copy, rehearse backup, migration, both restarts,
   historical row preservation, active stop, and failure on a second instance.
   Test broker and Telegram with mocks during rehearsal.
2. Confirm the current process's database identity and journal files. Choose a
   maintenance window. Stop the old service, disable every old launcher,
   verify that its process is gone, and fence its checkout lock if applicable.
   Reconcile all in-flight and unknown broker submissions before proceeding.
3. Take the final consistent backup using the SQLite Backup API wrapper
   `backup_sqlite.py ABSOLUTE_SOURCE ABSOLUTE_BACKUP`. Confirm integrity, retain
   the original and the backup separately, and restore a copy in rehearsal.
   Copying just the main file of an open WAL database is unsafe.
4. Start the replacement with `PAPER=1`, `AUTO_TRAINING_TRADING=0`,
   `DEMO_TEST_ENABLED=0`, and `DISABLE_BACKGROUND_WORKERS=1`. Verify HTTPS,
   viewer versus operator access, migration, history, the saved emergency stop,
   clock, and session boundaries. If a previously cleared stop was preserved,
   use the authorized stop action during commissioning before enabling
   automatic scheduling. Keep the old worker offline.
5. Verify read-only IQ Option connectivity, exact TRAINING account type and
   candle freshness, Telegram destination, and the web dashboard in a client
   browser. After explicit approval, enable only the TRAINING scheduler while
   the persistent stop remains active. An operator clears it explicitly
   after reviewing the complete preflight. Wait for a qualifying strategy
   signal. Never replay a missed slot or submit a demonstration order.

The configured WAT sessions are Morning 09:00–12:00, Afternoon 14:00–18:00
and Night 21:00–02:00. The Night reporting date is the session's starting
date. Each session permits up to 20 orders within a $100 budget and a $10
maximum stake per order. At a fixed $10 stake the session can take at most
10 qualifying orders.

## Telegram notifications

Morning, Afternoon and Night session reports use the existing client bot and
the supervised TRAINING scheduler. Set `TELEGRAM_TRAINING_NOTIFICATIONS=1`
on the backend only after approving and verifying the recipient. This adds
timely qualified-signal notices, broker-confirmed submissions and settlements,
unresolved-order notices, and scheduled-slot failure alerts. The notifier
reads SQLite independently of order submission and does not require a browser.

It starts recording its observation point on first startup, skips expired
entry signals, and limits catch-up to the previous 24 hours. The existing
delivery journal deduplicates notices. Telegram attempts with an unknown
outcome stay recorded for reconciliation. No additional SQLite migration
is required.

## Backups, monitoring and rollback

- Install the backup service and timer only after confirming the correct
  database path. The timer creates a new validated backup under
  `/var/lib/wealth-ai/backups` daily. Check `systemctl list-timers` and the
  backup journal for failures and freshness. Store encrypted off-host copies,
  set owner-approved retention, and restore a copy periodically.
- Monitor service and proxy health, TLS expiry, disk usage, time drift and
  backup age. Use authenticated `GET /health` and dashboard status to alert on
  a stopped or stale expected worker, stale verification, skipped slots and
  unresolved orders. Review pending, failed, and unknown Telegram deliveries.
  An intended stop or scheduled gap is different from a broken worker.
- For rollback, keep execution stopped, stop the replacement and verify its
  process has exited. Preserve its database and matching WAL/SHM in a
  separate recovery directory. Reconcile broker activity since the selected
  backup before returning to trading. Restore offline to a distinct file
  using the SQLite Backup API and verify integrity and the expected history.
  Do not attach old WAL/SHM files to the restored copy. Validate file
  ownership, the absolute path, and the emergency stop before restarting any
  compatible backend. An older backend predating durable stops must remain
  execution-disabled during rollback.

## Signal-only operation

The scanner is a separate process. It uses the existing SQLite file and strategy. Its broker tool allowlist is limited to list_assets and get_candles. Use the server-side IQ MCP configuration. No TRAINING balance ID or order permission is required by this scanner. Keep the deployment host clock synchronized so candle freshness and WAT slot timing agree with the broker.

The scanner is off by default. Before enabling it, deploy the candidate dashboard and backend, take a consistent SQLite backup, and allow the existing backend startup to apply the additive schema. Keep the persisted emergency stop active. Set SIGNAL_ONLY_ENABLED=1 alongside PAPER=1, DEMO_TEST_ENABLED=0, DISABLE_BACKGROUND_WORKERS=1, and AUTO_TRAINING_TRADING=0. Leave WEALTH_AI_HOSTED_TRAINING off. No flag change is needed for the legacy worker.

On Wispbyte, the hosted launcher starts the scanner as a separate child process after FastAPI initializes storage. It will show a stale heartbeat if the child exits while the API stays healthy. On systemd installations, install wealth-ai-signal-only.service and start it separately after the backend is healthy. Both processes must share the resolved absolute OWN_DB_PATH, and the scanner account needs write access to the SQLite parent directory and its scanner lock. Use just one method of starting the scanner.

The scanner stores the slot journal in signal_only_slots and attaches any qualifying selection to the existing signals table. Telegram notices are limited to the planned entry window. Session summaries use the existing delivery ledger and include skipped, blocked and failed slots. Sessions in which the scanner was never running have no report record until scheduling resumes. Uncertain deliveries stay held for review. The System dashboard shows the scanner and execution worker separately.

To disable signal-only operation, stop the dedicated scanner and remove its opt-in flag from the next startup. On Wispbyte disable the opt-in and restart the hosted demo through the approved deployment procedure. On systemd stop and disable the dedicated unit. Preserve the journal and delivery ledger for audit and keep order execution stopped.

## Execution windows, profit protection and Telegram controls

Execution is restricted to 09:00–10:00 and 15:00–16:00 Lagos time (UTC+01:00). Analysis and existing signal-only session times are separate. The final submission callback rechecks the execution window, persisted pause and profit stop, emergency stop, and closed-candle EMA 9/21. The loss cap, clock, account, asset, and existing order-permission checks still apply. Recorded reference levels are informational. An approved TRAINING order does not increase stake after a loss. A confirmed open position is still monitored after a pause or emergency stop.

The daily target defaults to $50. The execution ledger counts broker-identified settlements only. It uses broker net P/L where provided, with the existing broker P/L field as fallback. Separate fees are not inferred or subtracted twice. If settlement P/L is missing, status shows incomplete realised profit and new execution is blocked. Settlements use a recognised broker closure timestamp where supplied, otherwise the recorded confirmation timestamp. The daily stop stays latched after the threshold is reached, including if the target is subsequently raised. A new Lagos calendar day starts a new threshold check. Existing pauses and emergency stops still apply.

The Telegram control panel is opt-in through TELEGRAM_CONTROL_ENABLED=1. Configure TELEGRAM_OPERATOR_USER_IDS as the numeric sender IDs permitted in the owner chat. Configure TELEGRAM_VIEWER_USER_IDS for approved viewers in a shared client chat. For a private client chat, the sender must match the configured client chat ID. The operator can use /stake AMOUNT and /target AMOUNT, then confirm in the same chat within two minutes. /resume also requires confirmation and fresh TRAINING eligibility checks. Telegram has no emergency-stop clear command. Use the existing authenticated dashboard recovery procedure. Running a manual diagnostic Scan uses read-only brokerage methods and does not queue a Telegram signal or order.

Startup adds the daily_profit_stops, operator_control_audit, ema_scan_checks and order_settlement_clock tables and settlement index in the normal schema transaction. Settings and diagnostic audit entries use namespaced records in the existing kv table. No existing records or columns are rewritten. Back up the SQLite database with its backup API before a rollout. To roll back code, restore the previous release and keep execution disabled. The extra tables do not have to be removed. If rolling back to a pre-controls release, preserve the database backup and keep the emergency stop set since that release does not enforce the new pause and target policies.

The EMA check uses closed one-minute candles. An exploratory replay on 28 existing signals with usable candles retained 11 (5 directional wins, 5 losses, 1 tie on the entry candle). It filtered out 17 (6 wins, 10 losses, 1 tie). These are candle-direction proxies without settlement or payout data. Compare the unchanged and filtered strategies prospectively before enabling any autonomous TRAINING execution. Do not enable real-money execution.

## Blitz execution contract and activation boundary

The Blitz gateway documents an explicit numeric balance selector. The execution adapter verifies the configured TRAINING balance, checks the token's reported Blitz write scope, and sends numeric balance and asset identifiers with the current broker payout. There is no account fallback. Read-only market and balance checks still work when execution scope is unavailable.

The broker's tools/list describes TRAINING as the Practice target and regular balances as real money. The get_capabilities response reports token scope, not account permission; the gateway documents trading_access_denied for account restrictions that can still apply. A market check, a balance check, or a read-write token does not verify a fill. Keep hosted execution off until the account holder and broker have confirmed that the exact TRAINING account can submit a Practice Blitz order and the approved validation has a matched broker settlement. This release has no Real execution mode.

The authoritative broker settlement result is matched by position ID. Canceled positions are recorded as canceled, use the broker's net P/L when available, and end the signal run. Unconfirmed submissions remain held for reconciliation instead of being replayed after reconnect or restart. A Telegram signal or a candle comparison is never an execution or settlement record.

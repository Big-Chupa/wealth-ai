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

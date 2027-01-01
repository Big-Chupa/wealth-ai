# Wealth AI Deriv demo pilot

The Deriv worker runs separately from FastAPI, the IQ Option scanner and the
client Telegram bot. Its SQLite journal is independent of all IQ Option
records. The pilot evaluates three Deriv synthetic indices using Deriv's own
closed candles, the shared Wealth AI scoring, trend and confluence functions,
and a fresh entry check. Market behavior, fills and payouts differ across
brokers. Validate the strategy on the synthetic feed before arming.

The entry windows are 09:00–10:00 and 15:00–16:00 WAT, with the closing
times excluded. Select 60 or 120 seconds of expiry. The default is 60 seconds
and $1 USD in virtual funds. The $10 per-order, $100 per window and 20-order
ceilings still apply, along with a $50 WAT-day settled profit stop. The pilot
uses a single fixed stake per entry. An open or unresolved submission blocks
further buys. The Deriv pilot journal records confirmed settlements separately
from IQ Option signals and Telegram records.

## Wealth AI dashboard

The System and Trades panels display the hosted demo worker's heartbeat,
scheduled slot and confirmed settlements. The website reads these records
through its existing dashboard login. The worker publishes a snapshot every
20 seconds and the website polls every 15 seconds when open. A heartbeat
older than 150 seconds appears as stale.

For Bot-Hosting, save a private `deriv-dashboard-settings.json` in the launch
directory with `url` set to the trusted Wealth AI HTTPS origin followed by
`/api/deriv/snapshot` and `token` set to a generated feed-only secret. Install
the same secret as `data/deriv-dashboard-token` beside the Wispbyte launcher
and restrict both files to the service users. Keep these files out of source
control. The receiver stores the latest snapshot in a separate
`data/deriv-dashboard.sqlite3` file. The journal remains the settlement source.

The Deriv dashboard uses the existing viewer and operator login. Its Telegram
panel previews the latest closed 09:00–10:00 or 15:00–16:00 WAT session. A signed-in
operator can confirm delivery to the configured client. Scheduled delivery is
enabled by setting `DERIV_TELEGRAM_AUTOMATIC_AFTER_TS` on the Wispbyte dashboard
service to the Unix timestamp of the approved cutover. Sessions that closed
before that timestamp require an explicit send. Verify the client delivery and
message ID before disabling the separate signal scanner. Reports use the Deriv
demo journal, exclude one-off demo tests from strategy totals, and keep unknown
Telegram acknowledgements in the existing delivery ledger for reconciliation.

## Prepare an observation run

From the backend directory in an isolated Python environment:

```powershell
python -m pip install -r deriv_pilot/requirements.txt
python -m deriv_pilot probe
$env:DERIV_PILOT_DB = 'C:\absolute\path\deriv-demo.sqlite3'
python -m deriv_pilot init
python -m deriv_pilot observe
```

Point the journal at a new file in a private, persistent directory. Initialization
sets the emergency stop active. `observe` reads Deriv's public markets and
logs scheduled outcomes and eligible proposals. It uses no trading credentials.
Use `python -m deriv_pilot status` in another shell with the same journal path.
Review completed observation slots and revalidate the strategy before a demo run.

## Connect the demo account

Use a Deriv USD demo Options account. Register a PAT app in the
[Deriv Developer Dashboard](https://developers.deriv.com/dashboard/), then create
a PAT with the `trade` scope. On Windows, run the following from the backend directory:

```powershell
.\deriv_pilot\connect-demo.ps1
```

The helper prompts for the App ID and masks the PAT. It discovers active USD
demo Options accounts, verifies the selected demo session and saves the PAT
with Windows user-scoped encryption in the ignored pilot directory. Recheck
from the same Windows user with `.\deriv_pilot\connect-demo.ps1 -Stored`. This
connection check leaves the emergency stop active and sends no orders.

For a separate host, save `DERIV_APP_ID`, `DERIV_DEMO_ACCOUNT_ID`,
and `DERIV_PILOT_PAT` privately in the separate pilot process environment or
host's secret store. Keep the PAT out of chat, logs, source code and command
history. The optional settings are `DERIV_PILOT_EXPIRY_SECONDS` and
`DERIV_PILOT_STAKE_USD`.

Run `python -m deriv_pilot check-account`. It must verify both the selected
account type and the authenticated USD demo session. The worker only permits the
documented demo WebSocket origin and route for execution.

After an operator reviews observation results and explicitly approves demo
execution, stop any observation worker before using these commands:

```powershell
python -m deriv_pilot arm --confirm-demo-only
$env:DERIV_PILOT_EXECUTE = '1'
python -m deriv_pilot run
```

Run the pilot under a dedicated supervisor and keep exactly one copy per demo
account. Share the same persistent journal path across restarts. To stop new
orders, use `python -m deriv_pilot stop` in the pilot environment. A confirmed
open demo contract can still be checked by `python -m deriv_pilot reconcile`.

If the broker acknowledgement was lost, the journal holds that entry for
reconciliation and blocks new orders. Compare it against the Deriv demo account
history while stopped. This version has no automatic resolution or retry for
unknown fills. Keep the journal and have the ambiguous submission reviewed
before resuming.

## Wispbyte cutover

Use a separate Python server for this pilot. Keep the IQ Option service in its
own container. Extract the dedicated pilot archive in the new server's Files
tab and run it from Startup with `sh /home/container/wealth-ai-deriv-demo/start.sh preflight`.
The profile uses `/home/container/deriv-pilot-data/deriv-demo.sqlite3` for
persistent state and defaults to a $1 stake, 60-second expiry and execution disabled.
Configure the Deriv-only account ID, App ID and PAT as private server settings.

Initialize a temporary stopped pilot journal if needed for hosted preflight.
Verify public data, demo connectivity and both expiry quotes on Wispbyte. Before
arming the new worker, stop the PC pilot, verify it is fenced, reconcile any
outstanding Deriv demo orders, and use SQLite's backup API to copy the stopped
PC journal into the new server's persistent data directory. Keep the original
as the rollback copy. Run the same preflight against the transferred journal.

Run the explicit `arm --confirm-demo-only` command against that stopped
journal only after the handoff checks pass. Then use `start.sh run` with
`DERIV_PILOT_EXECUTE=1` on the hosted Deriv worker alone. Confirm the hosting
console reports readiness and the intended next WAT entry. Stop the hosted
worker before restoring the PC copy. The SQLite journal must follow whichever
worker is active so daily and session usage and unresolved orders survive.

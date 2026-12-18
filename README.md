# Wealth AI Web

A React web dashboard and FastAPI backend for monitoring the Wealth AI IQ Option
TRAINING workflow. The browser shows recorded signals, worker and session status,
trading risk, broker-confirmed outcomes, and Telegram delivery history. Viewer
and operator access are separate when production authentication is configured.

## Run locally from VS Code

Use Node 20.19+ or 22.12+ and Python 3.11+. Open the repository root in VS Code
and use two terminals.

**Terminal 1 — isolated FastAPI instance** (PowerShell)

```powershell
Set-Location backend
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
$env:PYTHON_DOTENV_DISABLED = '1'
$env:WEALTH_AI_DB_PROFILE = 'development'
$env:OWN_DB_PATH = Join-Path $PWD.Path '.local\walkthrough.db'
$env:PAPER = '1'
$env:AUTO_TRAINING_TRADING = '0'
$env:DEMO_TEST_ENABLED = '0'
$env:DISABLE_BACKGROUND_WORKERS = '1'
.\.venv\Scripts\python.exe -m uvicorn server:app --host 127.0.0.1 --port 8109
```

The walkthrough database starts empty. Add optional local viewer and operator
passwords in this terminal before startup to exercise login. Telegram credentials
belong in the backend environment. See the deployment environment example for
the variable names. Starting the walkthrough does not send a report.

**Terminal 2 — web dashboard**

```powershell
Set-Location web
npm.cmd ci
npm.cmd run dev
```

Open `http://127.0.0.1:5173/`. Vite forwards `/api` to the isolated backend on
port 8109. For a read-only demonstration, set `VITE_READ_ONLY_PREVIEW=1` before
starting Vite. This hides write controls and blocks browser requests for them.
Production controls still require server-side operator authorization.

## Check and build

```powershell
# From web/
npm.cmd ci
npm.cmd run build

# From backend/, with the isolated backend environment above
.\.venv\Scripts\python.exe -m pytest -q
```

The production frontend is a standard website built from `web/index.html`.
The generated `web/dist` directory contains the HTML, CSS, JavaScript and
other static assets. Clients open the hosted HTTPS URL and sign in with a
browser. The website requires no app installation or Expo runtime. It uses
`/api` on the same origin for live account and dashboard data.

For Vercel frontend hosting, use the [Vercel deployment guide](backend/deploy/VERCEL.md).

Deploy the generated `web/dist` static files to `/var/www/wealth-ai` on the
separate VPS only after deployment is approved. Caddy serves the site and
proxies same-origin `/api/*` to the loopback FastAPI listener.
See [the deployment and recovery guide](backend/deploy/DEMO_DEPLOYMENT.md)
and [the HTTPS-only placeholder guide](backend/deploy/HTTPS_PLACEHOLDER.md).

The browser uses an HTTP-only session cookie. Keep SQLite databases, backups,
credentials, and local build outputs outside Git. Add the owner-approved
GitHub remote only when the repository has been created.

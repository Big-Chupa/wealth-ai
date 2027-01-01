# Wealth AI on Vercel

## Services project

For the Vercel **Services** preset, use the repository root as the project
root. The root `vercel.json` builds `web` and the stateless `gateway`.
Browser requests to `/api` and `/api/*` go to the gateway. All other
requests go to the website. The website uses the same relative `/api` URL
as before and does not need a build-time backend URL.

For deployments approved to reach the separate backend, set the server-side
`WEALTH_AI_UPSTREAM_ORIGIN` variable in Vercel. Only the gateway reads it at
runtime. Use a trusted HTTPS origin without a path. The public gateway serves
the dashboard login and logout, Deriv demo status, the authenticated worker
snapshot feed and Deriv Telegram reporting. It preserves the `/api` prefix for
the Wispbyte receiver. Until configured, allowed API routes return an explicit
503. Configure dashboard authentication on the upstream backend before
connecting the gateway. The Deriv worker and its journal stay on the
always-on worker host.

The browser and the gateway do not call any private Vercel service. There
are no Vercel service bindings. Test from the repository root with
`vercel dev` when the Services-enabled CLI is available, keeping the
upstream unset or using a dedicated test API. On the deployed URL, check
cookie login, streaming or polling, and gateway/edge request timeouts.

## 1. Deploy the website as a single Vite project

Import `Big-Chupa/wealth-ai` from GitHub in Vercel after approving the GitHub
integration. Grant repository access only to this project. Use these settings:

| Setting | Value |
| --- | --- |
| Production branch | `main` |
| Root Directory | `web` |
| Framework Preset | Vite |
| Node.js | 22.x |
| Install Command | `npm ci` |
| Build Command | `npm run build` |
| Output Directory | `dist` |
| Frontend environment variables | None required |

`web/vercel.json` records the framework and build settings. Leave
`VITE_READ_ONLY_PREVIEW` unset for the complete site. `WEALTH_AI_BACKEND_URL`
applies to the local Vite development and preview servers. Browser requests
use same-origin `/api` in every build. Keep production secrets on the
backend host and out of Vercel and GitHub.

Deploy an approved revision and record the exact `vercel.app` URL shown by
Vercel. Test first load and direct links such as `/#signals`, `/#trades` and
`/#telegram`. Dashboard routes use URL fragments, so each direct request
fetches the root document and the browser opens the requested panel.
There is no catch-all rewrite that could return HTML to an API request.
The first deployment can verify the website loads. Login and live data
require the backend connection below. Share the client link after those
checks pass.

## 2. Connect the separate API host

Use the [controlled TRAINING deployment guide](DEMO_DEPLOYMENT.md) for the
always-on service, SQLite storage, backups, and cutover. An existing or
provider-assigned hostname with trusted HTTPS can be used for the backend
proxy. The client keeps using the Vercel-provided URL. Keep FastAPI on
loopback and expose only the approved routes through the HTTPS proxy.

Once the backend endpoint is approved and reachable, add a Vercel external
rewrite to `web/vercel.json`, replacing the example origin with that
endpoint. The destination below assumes the backend HTTPS proxy exposes
the API under `/api`, as the checked-in Caddy template does.

```json
{
  "source": "/api/:path*",
  "destination": "https://backend.example.invalid/api/:path*"
}
```

Add the rule under `rewrites` and deploy the approved change. Add the exact
browser origin, such as `https://wealth-ai.vercel.app`, to the backend's
`DASHBOARD_ALLOWED_ORIGINS`. Preserve the existing API allowlist and
`Cache-Control: no-store`. Verify that the proxy forwards the session cookie
and API errors correctly. The browser should receive its secure HTTP-only
session cookie on the Vercel hostname and continue using same-origin requests.
Only connect an approved deployment and origin to production.

## 3. Verify before client access

- From the actual Vercel URL, verify HTTPS, viewer login, sign-out, and all
  six sections against recorded backend data on desktop and mobile.
  Repeat direct links, refresh, browser Back, and close and reopen.
- Verify operator access separately. Check live updates and polling fallback,
  and confirm that protected API responses are never served from a shared cache.
- Check scheduler heartbeat, WAT session configuration, and Telegram delivery
  records on the backend independently. Use the controlled handover procedure
  before enabling any execution. Keep the persistent stop and account-mode
  safeguards in place.

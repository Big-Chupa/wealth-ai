# Wealth AI Web HTTPS setup

## Access

- For a new VPS, use an approved cloud project and an approved budget and
  region. The setup needs permission to create one Linux VM and manage its
  firewall. If the VPS already exists, use its public IP and a dedicated SSH
  account with sudo for installation. Authorize SSH with a public key.
- Use an existing domain and its current DNS provider. The setup needs
  permission to create the chosen subdomain's DNS record. If the domain
  owner handles DNS, send them the exact record after the VPS IP is known.
- Use the provider's member invitation or an authenticated console session.
  Keep passwords, one-time codes, billing details, and private keys out of chat.

## Setup on the new VPS only

1. Provision a separate Ubuntu VPS with a public IPv4 address. For the
   cloud firewall, allow TCP 80 and 443. Restrict SSH to the administrator's
   source IP or use the provider's console. Leave the existing Wealth AI
   machine and port 8099 outside this setup.
2. In the current DNS zone, create an `A` record for the chosen subdomain,
   such as `api`, pointing only to the new VPS. Add IPv6 only if the VPS
   can already accept HTTPS on that address. Check whether the name is already
   in use before writing any DNS record.
3. Install Caddy using the official package for the VPS operating system.
   On the new VPS, copy the placeholder Caddyfile into `/etc/caddy/Caddyfile`
   with the agreed hostname substituted for `api.example.com`. Validate and
   reload Caddy there.

   ```sh
   sudo caddy validate --config /etc/caddy/Caddyfile
   sudo systemctl reload caddy
   ```

4. From another network, check the server with HTTPS certificate validation
   enabled and open the same URL in the client's browser.

   ```sh
   curl -i https://api.example.com/
   curl -i https://api.example.com/health
   ```

   Expect HTTP 200 and the placeholder text at the root. Expect HTTP 503
   at `/health` while the application is absent.

5. Keep this hostname for the web dashboard. HTTPS is usable before a
   separately authorized deployment makes API login available.

The placeholder serves only static responses. It has no proxy target,
database, credentials, broker access, or trading worker.

References

- [Install Caddy](https://caddyserver.com/docs/install#debian-ubuntu-raspbian)
- [Run Caddy as a systemd service](https://caddyserver.com/docs/running#linux-service)
- [Caddy certificate and DNS requirements](https://caddyserver.com/docs/automatic-https#overview)

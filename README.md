# jarvis (jarvis) - personal agent with long-term memory (lite)

Milestones 1-2: **push ingestion**.

```
Gmail ─► Pub/Sub ─push(OIDC)─┐
Calendar ─web_hook(token)────┴► webhook (FastAPI) ─► RabbitMQ jarvis.signals ─► streams
   jarvis.s.notify.gmail / jarvis.s.notify.gcal ─► fetch workers ─► Postgres raw_events
   ─(outbox)─► jarvis.s.events.ingested   (consumed by the hot path in milestone 4)
scheduler: renew watches (12h) · reconcile signals (hourly)
```

Signals carry ids/cursors only - never mail or event content. Offsets live in Postgres,
committed in the same transaction as the data, so restarts and duplicate notifications are safe.

## 1. Prerequisites
- Docker Desktop (or Colima/OrbStack), `uv`, `cloudflared` (`brew install cloudflared`)
- A domain on Cloudflare (for a stable HTTPS hostname - Google Calendar requires a valid cert)

## 2. Local secrets & config
```bash
cp .env.example .env            # edit JARVIS_GOOGLE_ACCOUNT, hostnames, project ids
uv sync
uv run jarvis secrets init         # random passwords/keys into ./secrets (0600)
```

## 3. Tunnel (do this first: Google needs the hostname)
Pick a hostname on a domain whose DNS is on Cloudflare, e.g. `hooks.example.com`.
It is `<your-host>` below and goes into `.env` as `JARVIS_PUBLIC_BASE_URL=https://<your-host>`
and `JARVIS_PUBSUB_PUSH_AUDIENCE=https://<your-host>/hooks/gmail`.
```bash
cloudflared tunnel login                      # writes ~/.cloudflared/cert.pem
cloudflared tunnel create jarvis              # must succeed before 'route dns'
cloudflared tunnel list                       # shows jarvis and its <TUNNEL_ID>
cloudflared tunnel route dns jarvis <your-host>
mv ~/.cloudflared/7cb15f67-f54a-45d1-98c4-34b866b8da77.json secrets/cloudflared_credentials.json && chmod 600 secrets/cloudflared_credentials.json
cp infra/cloudflared/config.example.yml infra/cloudflared/config.yml        # compose: http://webhook:8080
cp infra/cloudflared/config.local.example.yml infra/cloudflared/config.local.yml  # native: set ABSOLUTE credentials path
cloudflared tunnel --config infra/cloudflared/config.local.yml ingress validate
```
Only `/hooks/gmail` and `/hooks/gcal` are exposed; everything else returns 404.

## 4. Google Cloud setup (one time)
1. Create a project; enable **Gmail API**, **Google Calendar API**, **Cloud Pub/Sub API**.
2. **OAuth consent screen**: External, add yourself as a test user, scopes
   `gmail.readonly` + `calendar.events`.
   ⚠ In *Testing* status, refresh tokens for these scopes **expire after 7 days**. For a
   long-running personal agent, switch the app to *In production* (unverified is fine for
   your own account; you'll see a warning screen once).
3. **Credentials → OAuth client ID → Desktop app**, download the JSON, then:
   `uv run jarvis auth google --client-file ~/Downloads/client_secret_XXX.json` and delete the download.
4. **Pub/Sub topic** `jarvis-gmail`; grant `gmail-api-push@system.gserviceaccount.com`
   the role **Pub/Sub Publisher** on that topic.
5. **Service account** `jarvis-pubsub-push` (no keys, no roles needed).
6. **Push subscription** `jarvis-gmail-push` on the topic. Delivery type must be **Push**, not
   Pull: a pull subscription stores notifications and never calls the webhook. If you use
   another name, set `JARVIS_PUBSUB_SUBSCRIPTION` to it, since the webhook rejects other
   subscriptions with 403:
   endpoint `https://<your-host>/hooks/gmail`, **Enable authentication** with the service
   account above, audience = the same endpoint URL (must equal `JARVIS_PUBSUB_PUSH_AUDIENCE`).
   Ack deadline 30s; enable a dead-letter topic if you like.

## 5. Run locally
```bash
docker compose up -d                       # postgres + rabbitmq (localhost only)
uv run jarvis db upgrade                      # schema, as jarvis_owner
uv run jarvis mq init                         # users, exchanges, streams
uv run jarvis secrets check

# four terminals (or use the 'app' profile below)
uv run jarvis webhook                         # 127.0.0.1:8080
cloudflared tunnel --config infra/cloudflared/config.local.yml run
uv run jarvis worker all
uv run jarvis scheduler                       # registers watches on start
```
Rehearse the EC2 layout locally: `docker compose --profile app --profile tunnel up -d --build`
(uses `infra/cloudflared/config.yml`). Run the tunnel in only one place at a time.

**Done when:** send yourself an email / edit a calendar event → within seconds
`uv run jarvis status` shows the new count, and logs show `gmail synced` / `gcal synced`.

## Operations
| Command | Purpose |
|---|---|
| `jarvis status` | cursors, watch expiry, stream offsets, parked count |
| `jarvis watch renew` | renew watches now |
| `jarvis sync now` | publish reconcile signals (incremental sync for both) |
| `jarvis failed ls` / `jarvis failed replay <id>` | inspect / retry parked signals |
| http://127.0.0.1:15672 | RabbitMQ UI (user `jarvis_admin`, password in `secrets/rabbit_admin_password`) |

## Tests
`uv run pytest` · `uv run ruff check src tests`

## Deploying to AWS
See [deploy/aws/README.md](deploy/aws/README.md): same compose file; secrets come from AWS
Secrets Manager into tmpfs; no inbound ports (tunnel dials out); admin via SSM.

## Security notes
- Webhook: OIDC JWT verified (signature, `aud`, `iss`, SA `email`, `email_verified`) for Gmail;
  per-channel HMAC token (constant-time compare) for Calendar; 64 KiB body cap; per-route rate
  limit; mailbox + subscription allow-list; no docs endpoints; 503 on broker failure so Google retries.
- Least privilege: Gmail read-only scope; Postgres `jarvis_app` has DML only; one RabbitMQ user per
  process with exchange/queue-scoped permissions; `guest` removed; ports bound to 127.0.0.1.
- Data: email bodies are stored (needed for memory extraction) in Postgres on an encrypted disk
  (FileVault locally, encrypted EBS on AWS); never logged. Logs contain ids/counts only; L3 values
  go through `e_tag()`.
- Email content is untrusted input - later milestones must pass it to Claude as data and gate
  every action in code.

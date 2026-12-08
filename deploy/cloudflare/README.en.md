# Self-Hosted Cloudflare Workers Private Snapshot Template (Recommended Cloud Option)

[简体中文](README.md) | English

This directory provides a complete, sanitized reference template for **Agent Confluo's private cloud snapshot architecture**: **one-way incremental HTTPS push from your workstation → your own Cloudflare Worker + KV + Zero Trust Access → read-only mobile/remote viewing**.

- **Available even when your workstation is asleep or offline**: Snapshots live in your own Cloudflare Workers KV namespace; no open ports or 24/7 host required.
- **Ultra-low KV write budget (only 1–2 writes per sync)**: Cloudflare KV Free tier provides `100,000` reads/day and **`1,000` writes/day** (resetting at 00:00 UTC). The publisher packs all snapshot slices and session turns into at most 2 indexed binary blobs (`pack:snaps` and `pack:turns`) that the Worker slices zero-copy after parsing a ~1 KB header. With the default `600s` (10-minute) change-gated interval, even 16 hours/day of continuous Agent coding stays under ~20% of the daily free write quota (and 0 writes while idle).
- **Defense-in-depth Zero Trust**: Browser routes require Cloudflare Access email OTP login + Worker-side RS256 JWT & email verification; push uploads require both an Access Service Token and a timing-safe `CONFLUO_SYNC_TOKEN` Bearer secret.
- **Fast mobile loads**: [build_assets.py](build_assets.py) extracts all 73 inline theme images into hashed static assets (1-year immutable browser cache), shrinking the HTML entry from ~6.7 MB to ~600 KB with strong `ETag / 304` validation.
- **Works with or without a custom domain**: A custom domain on Cloudflare DNS gives the best global reliability; without a domain, you can still use Cloudflare's free `*.workers.dev` URL and toggle **Enable Cloudflare Access** directly on the Worker.

---

## Included Files

| File | Purpose |
| :--- | :--- |
| [worker.mjs](worker.mjs) | Generic private Worker (RS256 Access JWT verification, zero-parse KV streaming, static asset cache & ETag/CSP headers) |
| [build_assets.py](build_assets.py) | Pure Python stdlib builder: produces slim `dist/` static assets and computes exact `HTML_ETAG`, `THEMES_ETAG`, and `HTML_CSP` |
| [wrangler.jsonc.example](wrangler.jsonc.example) | Wrangler configuration template (copy to gitignored `wrangler.jsonc`) |
| [cloud.json.example](cloud.json.example) | Local pusher config template (place at `~/.config/agent-confluo/cloud.json`, mode `0600`) |

---

## Setup Walkthrough

### Step 1: Create Workers KV and Cloudflare Access Policy

1. Sign in to the [Cloudflare Dashboard](https://dash.cloudflare.com), enable Zero Trust (Free tier supports up to 50 users), and note your Team Domain (`https://<your-team>.cloudflareaccess.com`).
2. Create a Workers KV namespace (e.g., `confluo-cloud-snapshots`) under **Storage & Databases → Workers KV** and note its `Namespace ID`.
3. Under **Zero Trust → Access → Service Auth → Service Tokens**, create a Service Token (e.g., `confluo-pusher`) and record its `Client ID` and `Client Secret`.
4. Under **Zero Trust → Access → Applications**, create a Self-hosted Application protecting your domain (or after deploying the Worker, enable **Cloudflare Access** directly on its `workers.dev` subdomain under **Settings → Domains & Routes**) with two policies:
   - **Allow (Browser viewing)**: `Include → Emails → your personal email` (Email One-Time PIN, e.g., 30-day session duration).
   - **Service Auth (Machine push)**: `Include → Service Token → confluo-pusher`.
   - Record the application's **Application Audience (AUD) Tag**.

### Step 2: Configure Wrangler & Build Slim Assets

```bash
cd deploy/cloudflare
cp wrangler.jsonc.example wrangler.jsonc
```

Edit `deploy/cloudflare/wrangler.jsonc` and fill in:
- `kv_namespaces[0].id`
- `vars.ACCESS_TEAM_DOMAIN`, `vars.ACCESS_AUD`, `vars.ALLOWED_EMAIL`, `vars.ALLOWED_HOST`, and `vars.ALLOWED_SERVICE_CLIENT_ID`
- If using a custom domain, uncomment `routes` and set `"workers_dev": false`.

Build `dist/` and automatically patch `HTML_ETAG`, `THEMES_ETAG`, and `HTML_CSP` into your `wrangler.jsonc`:

```bash
# Run from the repository root (built-in themes only by default)
python3 deploy/cloudflare/build_assets.py \
  --write-wrangler deploy/cloudflare/wrangler.jsonc

# Optionally include your local external custom themes privately:
# python3 deploy/cloudflare/build_assets.py \
#   --themes-dir ~/.config/agent-confluo/themes \
#   --write-wrangler deploy/cloudflare/wrangler.jsonc
```

### Step 3: Set Secret & Deploy

```bash
cd deploy/cloudflare

# Generate a strong random sync token (save it for Step 4)
python3 -c "import secrets; print(secrets.token_hex(32))"

# Store as an encrypted Worker secret (never committed to disk)
npx wrangler secret put CONFLUO_SYNC_TOKEN

# Deploy Worker + static assets
npx wrangler deploy
```

### Step 4: Configure Local Auto-Push (`cloud.json`)

Copy [cloud.json.example](cloud.json.example) to your private local config directory (outside any Git repository):

```bash
mkdir -p ~/.config/agent-confluo
cp deploy/cloudflare/cloud.json.example ~/.config/agent-confluo/cloud.json
chmod 600 ~/.config/agent-confluo/cloud.json
```

Fill in `endpoint` (`https://<your-host>/api/cloud/push`), `sync_token`, `cf_access_client_id`, and `cf_access_client_secret` (set `"include_titles": false` if you prefer redacting session titles and paths in cloud snapshots).

Trigger the initial push and verify:

```bash
confluo cloud push
confluo cloud status

# If using the local background login service, restart to enable automatic incremental pushes
confluo service restart
```

Open your domain on your phone or another computer, sign in with your one-time email code, and view your dashboard from anywhere. Whenever you pull frontend updates, re-run `build_assets.py` and `npx wrangler deploy`.

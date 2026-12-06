# Security Policy

## Local-First Security & Privacy Model

Agent Confluo is designed strictly for **single-user local workstations** (`127.0.0.1` / `localhost` / `::1`):

- **Loopback-Only Binding**: Refuses non-loopback `--host` values before binding sockets or scanning local logs.
- **HTTP Request Hardening**: Enforces exact bound-port loopback `Host` validation (anti-DNS-rebinding), exact same-origin `Origin` + `Sec-Fetch-Site` + `X-Confluo-Request: 1` CSRF protection on `POST` endpoints, body size limits (`64 KB`), and strict SHA-256 `Content-Security-Policy` (`script-src 'sha256-...'`, `connect-src 'self'`, `img-src 'self' data:`, `frame-ancestors 'none'`).
- **Zero External Browser Requests**: The dashboard HTML embeds static compiled CSS and assets directly with zero third-party CDNs or analytics.
- **Zero Side Effects on Third-Party Logs & DBs**: Rejects symlinks outside approved harness roots and copies third-party SQLite metadata files read-only into an isolated `0o700` temporary directory before opening them (`PRAGMA query_only=ON`), ensuring zero `-wal`/`-shm` creation or lock contention in third-party directories.
- **Private Local Cache**: Stores its own incremental index under a private `0o700` user cache directory (`0o600` database & sanitized quota cache) and stamps `PRAGMA application_id` to refuse overwriting unrelated SQLite databases.
- **Zero Credential Access**: Never reads `auth.json`, OAuth tokens, cookies, API keys, or OS keychains. Antigravity quota sync optionally invokes the official `agy usage --json` CLI binary only when installed and explicitly triggered or past cooldown (configurable to `仅手动`).

> **Multi-user host note**: Loopback TCP ports on shared multi-user machines do not isolate other local OS users. Run Agent Confluo only on personal single-user workstations.

## Reporting a Vulnerability

Please **do not** open public issues for security vulnerabilities. Report suspected security issues privately via GitHub Security Advisories (or contact the repository maintainers directly) with reproduction steps and affected versions. We aim to acknowledge reports within 72 hours.

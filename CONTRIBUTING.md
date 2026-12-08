# Contributing to Agent Confluo

Thank you for your interest in contributing to Agent Confluo!

## Core Engineering Invariants

All pull requests must preserve these non-negotiable guarantees:

1. **Zero external Python runtime dependencies** — Python `3.10+` standard library only.
2. **Zero external browser network requests** — never introduce external `<script>`, `<link>`, font, or CDN URLs into `agent_confluo/web/index.html`.
3. **Strict read-only isolation** — never write to, lock, or create sidecar files in third-party agent directories (`~/.codex`, `~/.claude`, `~/.gemini/antigravity`, `~/.pi`, `<T3_HOME>`). Always use `open_third_party_sqlite_ro()` and `is_safe_regular_file()`.
4. **Zero credential access** — never read `auth.json`, API keys, OAuth tokens, cookies, or keychains.
5. **Loopback-only HTTP server** — maintain strict `Host`, `Origin`, CSRF header, and SHA-256 CSP enforcement.
6. **Honest metrics** — never fabricate synthetic durations, speeds, or quota percentages when source log metrics are absent.

## Local Development & Testing

```bash
# Run the full unit test suite (isolated synthetic temp fixtures)
python3 -m unittest discover -s tests -v

# Run in 100% synthetic demo mode (zero local logs read)
python3 -m agent_confluo --demo --no-open

# Validate inline frontend JS syntax (requires Node.js)
python3 -c "
import pathlib, re, subprocess, tempfile
html = pathlib.Path('agent_confluo/web/index.html').read_text(encoding='utf-8')
scripts = re.findall(r'<script>(.*?)</script>', html, re.S)
with tempfile.NamedTemporaryFile('w', suffix='.js', delete=False) as f:
    f.write('\n'.join(scripts))
    p = f.name
r = subprocess.run(['node', '--check', p], capture_output=True, text=True)
pathlib.Path(p).unlink(missing_ok=True)
assert r.returncode == 0, r.stderr
print('JS syntax OK')
"
```

## Submitting Changes

- Include focused regression tests in `tests/test_agent_confluo.py` using isolated temporary directories (never relying on developer-machine logs).
- Keep commits concise and ensure all CI checks pass across macOS, Linux, and Windows.

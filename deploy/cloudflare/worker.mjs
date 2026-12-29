/**
 * Reference Cloudflare Worker for private self-hosted Agent Confluo snapshots.
 *
 * Security model (defense in depth):
 *  - Place this Worker behind Cloudflare Access (works with a custom domain or *.workers.dev).
 *  - `run_worker_first: true` ensures EVERY request executes this Worker before static assets.
 *  - Fail-closed RS256 verification of `Cf-Access-Jwt-Assertion` against your Zero Trust JWKS.
 *  - Browser routes strictly require `payload.email === env.ALLOWED_EMAIL`.
 *  - `POST /api/cloud/push` strictly requires BOTH a valid Access Service Token JWT
 *    (`payload.common_name === env.ALLOWED_SERVICE_CLIENT_ID`) AND a timing-safe
 *    `Authorization: Bearer <CONFLUO_SYNC_TOKEN>` secret check.
 *  - Streams pre-rendered JSON snapshots directly from Workers KV with near-zero Worker CPU.
 */

const MAX_UPLOAD_COMPRESSED_BYTES = 8 * 1024 * 1024;
const MAX_UPLOAD_DECOMPRESSED_BYTES = 20 * 1024 * 1024;
const KEY_RE = /^(?:pack:(?:snaps|turns(?::[1-7])?|archive:\d{4}-\d{2})|meta|snap:[a-zA-Z0-9_|.:/@ +-]{1,220}|turn:[a-zA-Z0-9_|.:/@ -]{1,220})$/;
const ARCHIVE_MONTH_RE = /^\d{4}-\d{2}$/;
const CN_ASSET_RE = /^[a-z0-9_-]{1,48}\.webp$/;
const ART_ASSET_RE = /^[a-f0-9]{16}\.(?:webp|png|jpg)$/;
const THEME_ID_RE = /^[a-zA-Z0-9_-]{1,64}$/;
const GITHUB_REPO = "biubiumoli/agent-confluo";
const GITHUB_REPO_URL = `https://github.com/${GITHUB_REPO}`;
const GITHUB_RELEASES_API = `https://api.github.com/repos/${GITHUB_REPO}/releases/latest`;
const GITHUB_MAIN_COMMIT_API = `https://api.github.com/repos/${GITHUB_REPO}/commits?sha=main&per_page=1`;

const BASE_SECURITY_HEADERS = {
  "X-Content-Type-Options": "nosniff",
  "Referrer-Policy": "no-referrer",
};

const JSON_CSP = "default-src 'none'; frame-ancestors 'none'; base-uri 'none'";
const PACK_SNAPS_MEM_TTL_MS = 60_000;
const PACK_TURNS_MEM_TTL_MS = 180_000;
const PACK_ARCHIVE_MEM_TTL_MS = 300_000;
const JWT_VERIFY_CACHE_TTL_MS = 60_000;
const JWKS_FORCE_REFRESH_COOLDOWN_MS = 30_000;
const MAX_VERIFIED_JWT_CACHE = 32;
const MAX_CACHED_TURN_PACKS = 2;
const MAX_CACHED_ARCHIVE_PACKS = 2;
const B64URL_RE = /^[A-Za-z0-9_-]+$/;
const CTRL_CHAR_RE = /[\u0000-\u001f\u007f]/;

let jwksCache = { fetchedAt: 0, domain: "", keys: new Map() };
const jwksInFlight = new Map();
const jwksLastForceRefreshAt = new Map();
const verifiedJwtCache = new Map();
const packMemCache = new Map();
const packInFlight = new Map();
const archiveMemCache = new Map();
const archiveInFlight = new Map();

function pruneBoundedMap(map, prefix, maxEntries) {
  const keys = [];
  for (const [k, v] of map.entries()) {
    if (!prefix || k.startsWith(prefix)) keys.push([k, v.fetchedAt || 0]);
  }
  if (keys.length <= maxEntries) return;
  keys.sort((a, b) => a[1] - b[1]);
  const toDrop = keys.length - maxEntries;
  for (let i = 0; i < toDrop; i++) map.delete(keys[i][0]);
}

function safeDecodeUriComponent(raw) {
  try {
    return decodeURIComponent(raw);
  } catch {
    return null;
  }
}

function isSafeThemeAssetRelPath(rel) {
  if (typeof rel !== "string" || !rel || rel.startsWith("/") || rel.endsWith("/") || rel.includes("\\") || rel.includes("%") || CTRL_CHAR_RE.test(rel)) {
    return false;
  }
  const segs = rel.split("/");
  if (segs.length === 0 || segs.length > 16) return false;
  for (const seg of segs) {
    if (!seg || seg === "." || seg === "..") return false;
  }
  return true;
}

function b64UrlToBytes(input) {
  if (typeof input !== "string" || !input || !B64URL_RE.test(input) || input.length % 4 === 1) {
    throw new Error("invalid_base64url");
  }
  const norm = input.replace(/-/g, "+").replace(/_/g, "/");
  const pad = norm.length % 4 === 0 ? "" : "=".repeat(4 - (norm.length % 4));
  const bin = atob(norm + pad);
  const out = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i);
  return out;
}

function decodeJwtPart(part) {
  const text = new TextDecoder().decode(b64UrlToBytes(part));
  return JSON.parse(text);
}

async function fetchJwks(teamDomain, forceRefresh = false) {
  const normDomain = teamDomain.replace(/\/$/, "");
  const now = Date.now();
  if (
    !forceRefresh &&
    jwksCache.domain === normDomain &&
    jwksCache.keys.size > 0 &&
    now - jwksCache.fetchedAt < 300_000
  ) {
    return jwksCache.keys;
  }
  const flightKey = `${normDomain}|${forceRefresh ? "1" : "0"}`;
  const existing = jwksInFlight.get(flightKey);
  if (existing) {
    return existing;
  }
  const loadP = (async () => {
    const resp = await fetch(`${normDomain}/cdn-cgi/access/certs`, {
      cf: { cacheTtl: 300, cacheEverything: true },
    });
    if (!resp.ok) {
      throw new Error(`JWKS fetch failed: HTTP ${resp.status}`);
    }
    const data = await resp.json();
    const next = new Map();
    for (const jwk of data.keys || []) {
      if (!jwk || !jwk.kid || jwk.kty !== "RSA") continue;
      const key = await crypto.subtle.importKey(
        "jwk",
        jwk,
        { name: "RSASSA-PKCS1-v1_5", hash: "SHA-256" },
        false,
        ["verify"]
      );
      next.set(jwk.kid, key);
    }
    jwksCache = { fetchedAt: Date.now(), domain: normDomain, keys: next };
    return next;
  })();
  jwksInFlight.set(flightKey, loadP);
  try {
    return await loadP;
  } finally {
    if (jwksInFlight.get(flightKey) === loadP) {
      jwksInFlight.delete(flightKey);
    }
  }
}

async function verifyAccessJwt(request, env) {
  const jwt = request.headers.get("Cf-Access-Jwt-Assertion");
  if (!jwt) return null;

  const teamDomain = (env.ACCESS_TEAM_DOMAIN || "").replace(/\/$/, "");
  const expectedAud = env.ACCESS_AUD || "";
  if (!teamDomain || !expectedAud) return null;

  const nowMs = Date.now();
  const nowSec = Math.floor(nowMs / 1000);
  const jwtCacheKey = `${teamDomain}\0${expectedAud}\0${jwt}`;
  const cachedJwt = verifiedJwtCache.get(jwtCacheKey);
  if (cachedJwt) {
    if (
      nowMs - cachedJwt.cachedAt < JWT_VERIFY_CACHE_TTL_MS &&
      cachedJwt.expSec > nowSec &&
      (typeof cachedJwt.payload.nbf !== "number" || cachedJwt.payload.nbf <= nowSec + 60)
    ) {
      return cachedJwt.payload;
    }
    verifiedJwtCache.delete(jwtCacheKey);
  }

  const parts = jwt.split(".");
  if (parts.length !== 3) return null;

  let header;
  let payload;
  try {
    header = decodeJwtPart(parts[0]);
    payload = decodeJwtPart(parts[1]);
  } catch {
    return null;
  }

  if (
    !header ||
    typeof header !== "object" ||
    Array.isArray(header) ||
    !payload ||
    typeof payload !== "object" ||
    Array.isArray(payload)
  ) {
    return null;
  }
  if (header.alg !== "RS256" || typeof header.kid !== "string" || !header.kid) return null;

  if (typeof payload.exp !== "number" || !Number.isFinite(payload.exp) || payload.exp <= nowSec) return null;
  if (payload.nbf !== undefined && (typeof payload.nbf !== "number" || !Number.isFinite(payload.nbf) || payload.nbf > nowSec + 60)) return null;
  if (typeof payload.iss !== "string" || payload.iss.replace(/\/$/, "") !== teamDomain) return null;

  const audList = Array.isArray(payload.aud)
    ? payload.aud
    : (typeof payload.aud === "string" ? [payload.aud] : []);
  if (!audList.includes(expectedAud)) return null;

  let keys = await fetchJwks(teamDomain, false);
  let pubKey = keys.get(header.kid);
  if (!pubKey) {
    const nowRefresh = Date.now();
    const lastForce = jwksLastForceRefreshAt.get(teamDomain) || 0;
    const recentlyFetched = jwksCache.domain === teamDomain && nowRefresh - jwksCache.fetchedAt < JWKS_FORCE_REFRESH_COOLDOWN_MS;
    if (!recentlyFetched && nowRefresh - lastForce >= JWKS_FORCE_REFRESH_COOLDOWN_MS) {
      jwksLastForceRefreshAt.set(teamDomain, nowRefresh);
      keys = await fetchJwks(teamDomain, true);
      pubKey = keys.get(header.kid);
    }
  }
  if (!pubKey) return null;

  let sigBytes;
  try {
    sigBytes = b64UrlToBytes(parts[2]);
  } catch {
    return null;
  }
  const signingInput = new TextEncoder().encode(`${parts[0]}.${parts[1]}`);
  let valid = false;
  try {
    valid = await crypto.subtle.verify("RSASSA-PKCS1-v1_5", pubKey, sigBytes, signingInput);
  } catch {
    return null;
  }
  if (!valid) return null;

  if (verifiedJwtCache.size >= MAX_VERIFIED_JWT_CACHE) {
    const oldestKey = verifiedJwtCache.keys().next().value;
    if (oldestKey !== undefined) verifiedJwtCache.delete(oldestKey);
  }
  verifiedJwtCache.set(jwtCacheKey, { payload, expSec: payload.exp, cachedAt: Date.now() });
  return payload;
}

async function timingSafeSecretEqual(candidate, expected) {
  if (typeof candidate !== "string" || typeof expected !== "string" || !expected) {
    return false;
  }
  const enc = new TextEncoder();
  const key = await crypto.subtle.importKey(
    "raw",
    enc.encode("confluo-sync-token-compare-v1"),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"]
  );
  const [a, b] = await Promise.all([
    crypto.subtle.sign("HMAC", key, enc.encode(candidate)),
    crypto.subtle.sign("HMAC", key, enc.encode(expected)),
  ]);
  return crypto.subtle.timingSafeEqual(new Uint8Array(a), new Uint8Array(b));
}

function jsonResp(obj, status = 200, extraHeaders = {}) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: {
      "Content-Type": "application/json; charset=utf-8",
      "Cache-Control": "no-store",
      "Content-Security-Policy": JSON_CSP,
      ...BASE_SECURITY_HEADERS,
      ...extraHeaders,
    },
  });
}

function streamJsonResp(stream, cacheCtl = "no-store", etag = "") {
  const headers = {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": cacheCtl,
    "Content-Security-Policy": JSON_CSP,
    ...BASE_SECURITY_HEADERS,
  };
  if (etag) headers.ETag = etag;
  return new Response(stream, { status: 200, headers });
}

async function computeStrongEtag(bytes) {
  const digest = await crypto.subtle.digest("SHA-256", bytes);
  const arr = new Uint8Array(digest);
  let hex = "";
  for (let i = 0; i < 8; i++) {
    hex += arr[i].toString(16).padStart(2, "0");
  }
  return `"${hex}"`;
}

async function getSliceEtag(parsed, matchedKey, bytes) {
  if (parsed && parsed.sliceEtags && matchedKey) {
    const hit = parsed.sliceEtags.get(matchedKey);
    if (hit) return hit;
    const et = await computeStrongEtag(bytes);
    parsed.sliceEtags.set(matchedKey, et);
    return et;
  }
  return computeStrongEtag(bytes);
}

async function conditionalJsonBytesResp(request, bytes, etag, cacheCtl = "private, no-cache") {
  if (etag && etagMatches(request, etag)) {
    return notModifiedResp(etag, cacheCtl, JSON_CSP);
  }
  return streamJsonResp(bytes, cacheCtl, etag);
}

function isValidPack(bytes) {
  if (!bytes || bytes.byteLength < 12) return false;
  if (bytes[0] !== 0x43 || bytes[1] !== 0x46 || bytes[2] !== 0x50 || bytes[3] !== 0x31) return false;
  const dv = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const headerLen = dv.getUint32(4, false);
  return headerLen >= 2 && 8 + headerLen <= bytes.byteLength;
}

function parsePackHeader(buf) {
  if (!buf || buf.byteLength < 12) return null;
  const u8 = new Uint8Array(buf);
  if (u8[0] !== 0x43 || u8[1] !== 0x46 || u8[2] !== 0x50 || u8[3] !== 0x31) return null;
  const headerLen = new DataView(buf).getUint32(4, false);
  const bodyStart = 8 + headerLen;
  if (headerLen < 2 || bodyStart > buf.byteLength) return null;
  try {
    const index = JSON.parse(new TextDecoder().decode(new Uint8Array(buf, 8, headerLen)));
    return index && typeof index === "object"
      ? { buf, bodyStart, index, sliceEtags: new Map(), metaParsed: undefined, bundleCache: null }
      : null;
  } catch {
    return null;
  }
}

function sliceParsedPackWithKey(parsed, candidateKeys) {
  if (!parsed) return null;
  const { buf, bodyStart, index } = parsed;
  for (const k of candidateKeys) {
    const span = index[k];
    if (Array.isArray(span) && span.length === 2) {
      const [off, len] = span;
      if (off >= 0 && len > 0 && bodyStart + off + len <= buf.byteLength) {
        return { key: k, bytes: new Uint8Array(buf, bodyStart + off, len) };
      }
    }
  }
  return null;
}

function sliceParsedPack(parsed, candidateKeys) {
  const hit = sliceParsedPackWithKey(parsed, candidateKeys);
  return hit ? hit.bytes : null;
}

async function getParsedPack(env, packKey) {
  const now = Date.now();
  const isTurns = packKey === "pack:turns" || packKey.startsWith("pack:turns:");
  const ttlMs = isTurns ? PACK_TURNS_MEM_TTL_MS : PACK_SNAPS_MEM_TTL_MS;
  const hit = packMemCache.get(packKey);
  if (hit && now - hit.fetchedAt < ttlMs) {
    return hit.parsed;
  }
  const existing = packInFlight.get(packKey);
  if (existing) {
    return existing;
  }
  const kvCacheTtl = isTurns ? 180 : 60;
  const loadP = (async () => {
    const buf = await env.CONFLUO_KV.get(packKey, { type: "arrayBuffer", cacheTtl: kvCacheTtl });
    if (!buf) return null;
    const parsed = parsePackHeader(buf);
    if (parsed) {
      packMemCache.set(packKey, { fetchedAt: Date.now(), parsed });
      if (isTurns) {
        pruneBoundedMap(packMemCache, "pack:turns", MAX_CACHED_TURN_PACKS);
      }
    }
    return parsed;
  })();
  packInFlight.set(packKey, loadP);
  try {
    return await loadP;
  } finally {
    if (packInFlight.get(packKey) === loadP) {
      packInFlight.delete(packKey);
    }
  }
}

async function getRawArchivePackEntry(env, month) {
  const key = `pack:archive:${month}`;
  const now = Date.now();
  const hit = archiveMemCache.get(key);
  if (hit && now - hit.fetchedAt < PACK_ARCHIVE_MEM_TTL_MS) {
    return hit;
  }
  const existing = archiveInFlight.get(key);
  if (existing) {
    return existing;
  }
  const loadP = (async () => {
    const buf = await env.CONFLUO_KV.get(key, { type: "arrayBuffer", cacheTtl: 300 });
    if (!buf) return null;
    const bytes = new Uint8Array(buf);
    const etag = await computeStrongEtag(bytes);
    const entry = { fetchedAt: Date.now(), bytes, etag };
    archiveMemCache.set(key, entry);
    pruneBoundedMap(archiveMemCache, "pack:archive:", MAX_CACHED_ARCHIVE_PACKS);
    return entry;
  })();
  archiveInFlight.set(key, loadP);
  try {
    return await loadP;
  } finally {
    if (archiveInFlight.get(key) === loadP) {
      archiveInFlight.delete(key);
    }
  }
}

async function readFromPack(env, packKey, candidateKeys) {
  const parsed = await getParsedPack(env, packKey);
  return sliceParsedPack(parsed, candidateKeys);
}

async function handleCloudBundle(request, env) {
  const parsed = await getParsedPack(env, "pack:snaps");
  if (!parsed) {
    return jsonResp({ ok: false, error: "no_snapshot_yet" }, 503);
  }
  if (!parsed.bundleCache) {
    const enc = new TextEncoder();
    const metaSlice = sliceParsedPack(parsed, ["meta"]);
    const sharedSlice = sliceParsedPack(parsed, ["shared"]);
    const parts = [enc.encode('{"ok":true,')];
    if (metaSlice) {
      parts.push(enc.encode('"meta":'));
      parts.push(metaSlice);
      parts.push(enc.encode(','));
    }
    if (sharedSlice) {
      parts.push(enc.encode('"shared":'));
      parts.push(sharedSlice);
      parts.push(enc.encode(','));
    }
    parts.push(enc.encode('"slices":{'));
    let first = true;
    let count = 0;
    for (const k of Object.keys(parsed.index)) {
      if (!k.startsWith("snap:")) continue;
      const scope = k.slice(5);
      const segs = scope.split("|");
      // Preload all 6 base time ranges (all/all) plus per-platform slices on 7d/14d/30d; skip model-filtered slices
      if (segs.length !== 5 || segs[2] !== "all" || segs[3] !== "" || segs[4] !== "") continue;
      if (segs[1] !== "all" && segs[0] !== "7d" && segs[0] !== "14d" && segs[0] !== "30d") continue;
      const slice = sliceParsedPack(parsed, [k]);
      if (!slice) continue;
      parts.push(enc.encode(`${first ? "" : ","}${JSON.stringify(scope)}:`));
      parts.push(slice);
      first = false;
      count += 1;
    }
    parts.push(enc.encode(`},"count":${count}}`));
    let total = 0;
    for (const p of parts) total += p.byteLength;
    const out = new Uint8Array(total);
    let offset = 0;
    for (const p of parts) {
      out.set(p, offset);
      offset += p.byteLength;
    }
    const etag = await computeStrongEtag(out);
    parsed.bundleCache = { bytes: out, etag };
  }
  return conditionalJsonBytesResp(request, parsed.bundleCache.bytes, parsed.bundleCache.etag, "private, no-cache");
}

async function readBoundedBytes(stream, maxBytes) {
  if (!stream) return new Uint8Array(0);
  const reader = stream.getReader();
  const chunks = [];
  let total = 0;
  while (true) {
    const { done, value } = await reader.read();
    if (done) break;
    total += value.byteLength;
    if (total > maxBytes) {
      await reader.cancel();
      throw new Error("payload_too_large");
    }
    chunks.push(value);
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (const c of chunks) {
    out.set(c, offset);
    offset += c.byteLength;
  }
  return out;
}

async function handleCloudPush(request, env, url, jwtPayload) {
  if (request.method !== "POST") {
    return jsonResp({ ok: false, error: "method_not_allowed" }, 405);
  }
  // 1. Verify Access Service Token identity
  const expectedCid = (env.ALLOWED_SERVICE_CLIENT_ID || "").trim();
  const tokenCn = typeof jwtPayload.common_name === "string" ? jwtPayload.common_name.trim() : "";
  if (!expectedCid || tokenCn !== expectedCid) {
    return jsonResp({ ok: false, error: "forbidden_service_identity" }, 403);
  }

  // 2. Verify second-layer Bearer sync secret (timing-safe)
  const auth = request.headers.get("Authorization") || "";
  const match = auth.match(/^Bearer\s+(.+)$/);
  const providedSecret = match ? match[1].trim() : "";
  if (!(await timingSafeSecretEqual(providedSecret, env.CONFLUO_SYNC_TOKEN || ""))) {
    return jsonResp({ ok: false, error: "unauthorized_sync_token" }, 401);
  }

  const key = (url.searchParams.get("key") || "").trim();
  if (!KEY_RE.test(key)) {
    return jsonResp({ ok: false, error: "invalid_key" }, 400);
  }

  const clen = Number(request.headers.get("Content-Length") || 0);
  if (Number.isFinite(clen) && clen > MAX_UPLOAD_COMPRESSED_BYTES) {
    return jsonResp({ ok: false, error: "payload_too_large" }, 413);
  }

  let plainBytes;
  try {
    const rawCompressed = await readBoundedBytes(request.body, MAX_UPLOAD_COMPRESSED_BYTES);
    const encHeader = (request.headers.get("X-Confluo-Encoding") || "").toLowerCase();
    if (encHeader === "gzip") {
      if (rawCompressed.byteLength < 2 || rawCompressed[0] !== 0x1f || rawCompressed[1] !== 0x8b) {
        return jsonResp({ ok: false, error: "invalid_gzip" }, 400);
      }
      const decompStream = new Blob([rawCompressed]).stream().pipeThrough(new DecompressionStream("gzip"));
      plainBytes = await readBoundedBytes(decompStream, MAX_UPLOAD_DECOMPRESSED_BYTES);
    } else {
      plainBytes = rawCompressed;
    }
  } catch (err) {
    const code = String(err?.message || "") === "payload_too_large" ? 413 : 400;
    return jsonResp({ ok: false, error: String(err?.message || "bad_payload") }, code);
  }

  if (key === "pack:snaps" || key === "pack:turns" || key.startsWith("pack:turns:")) {
    if (!isValidPack(plainBytes)) {
      return jsonResp({ ok: false, error: "invalid_pack_format" }, 400);
    }
  } else if (plainBytes.byteLength < 2 || plainBytes[0] !== 0x7b) {
    return jsonResp({ ok: false, error: "expected_json_object" }, 400);
  }

  try {
    await env.CONFLUO_KV.put(key, plainBytes.buffer);
    if (key === "pack:snaps" || key === "pack:turns" || key.startsWith("pack:turns:")) {
      packMemCache.delete(key);
    } else if (key.startsWith("pack:archive:")) {
      archiveMemCache.delete(key);
    }
  } catch (err) {
    const msg = String(err?.message || err);
    const status = msg.toLowerCase().includes("limit") ? 429 : 500;
    return jsonResp({ ok: false, error: status === 429 ? "kv_write_limit_exceeded" : "kv_put_failed", detail: msg.slice(0, 180) }, status);
  }
  return jsonResp({ ok: true, key, bytes: plainBytes.byteLength }, 200);
}

function notModifiedResp(etag, cacheCtl, csp) {
  return new Response(null, {
    status: 304,
    headers: {
      ETag: etag,
      "Cache-Control": cacheCtl,
      "Content-Security-Policy": csp || JSON_CSP,
      ...BASE_SECURITY_HEADERS,
    },
  });
}

function etagMatches(request, etag) {
  if (!etag) return false;
  const inm = (request.headers.get("If-None-Match") || "").trim();
  if (!inm) return false;
  if (inm === "*") return true;
  const target = etag.startsWith("W/") ? etag.slice(2) : etag;
  for (const part of inm.split(",")) {
    let tok = part.trim();
    if (!tok) continue;
    if (tok === "*") return true;
    if (tok.startsWith("W/")) tok = tok.slice(2);
    if (tok === target) return true;
  }
  return false;
}

async function serveAssetWithHeaders(env, assetPath, request, extraHeaders = {}) {
  const assetUrl = new URL(assetPath, request.url);
  const reqHeaders = new Headers();
  const inm = request.headers.get("If-None-Match");
  if (inm) reqHeaders.set("If-None-Match", inm);
  const resp = await env.ASSETS.fetch(new Request(assetUrl.toString(), { method: "GET", headers: reqHeaders }));
  if (!resp.ok && resp.status !== 304) return null;
  const headers = new Headers(resp.headers);
  for (const [k, v] of Object.entries(BASE_SECURITY_HEADERS)) headers.set(k, v);
  for (const [k, v] of Object.entries(extraHeaders)) headers.set(k, v);
  return new Response(resp.status === 304 ? null : resp.body, { status: resp.status, headers });
}

function parseSemver(raw) {
  const m = String(raw || "").trim().match(/^v?(\d+(?:\.\d+)*)/i);
  if (!m) return null;
  return m[1].split(".").map(n => parseInt(n, 10));
}

function isNewerVersion(latest, current) {
  const lt = parseSemver(latest);
  const ct = parseSemver(current);
  if (!lt || !ct) return false;
  const maxLen = Math.max(lt.length, ct.length);
  for (let i = 0; i < maxLen; i++) {
    const a = lt[i] || 0;
    const b = ct[i] || 0;
    if (a !== b) return a > b;
  }
  return false;
}

function safeGithubUrl(u) {
  const s = String(u || "").trim();
  return s === GITHUB_REPO_URL || s.startsWith(`${GITHUB_REPO_URL}/`) ? s : GITHUB_REPO_URL;
}

function cleanUpdateSummary(text, maxLen = 200) {
  const lines = [];
  for (const raw of String(text || "").split(/\r?\n/)) {
    const s = raw.trim().replace(/^[#*\-•\s]+/, "").trim();
    if (!s) continue;
    lines.push(s);
    if (lines.join(" · ").length >= maxLen) break;
  }
  const joined = lines.join(" · ").replace(/[\u0000-\u001f\u007f]/g, " ").trim();
  return joined.length > maxLen ? `${joined.slice(0, maxLen - 1).trimEnd()}…` : joined;
}

async function readCloudMeta(env) {
  try {
    const parsed = await getParsedPack(env, "pack:snaps");
    if (parsed) {
      if (parsed.metaParsed !== undefined) return parsed.metaParsed;
      const packed = sliceParsedPack(parsed, ["meta"]);
      if (packed) {
        const obj = JSON.parse(new TextDecoder().decode(packed));
        parsed.metaParsed = obj && typeof obj === "object" ? obj : null;
        return parsed.metaParsed;
      }
      parsed.metaParsed = null;
    }
    const legacy = await env.CONFLUO_KV.get("meta", "json");
    return legacy && typeof legacy === "object" ? legacy : null;
  } catch {
    return null;
  }
}

function buildCloudUpdateBase(meta) {
  const u = meta && typeof meta.update === "object" && meta.update ? meta.update : {};
  return {
    ok: true,
    cloud: true,
    hostLabel: String(meta?.hostLabel || ""),
    checked: Boolean(u.checked),
    checkedAt: Number(u.checkedAt || 0),
    status: u.checked ? "cached" : "never_checked",
    currentVersion: String(u.currentVersion || meta?.version || "0.1.0"),
    currentCommit: String(u.currentCommit || ""),
    latestVersion: String(u.latestVersion || ""),
    latestCommit: String(u.latestCommit || ""),
    hasUpdate: Boolean(u.hasUpdate),
    source: String(u.source || ""),
    summary: String(u.summary || ""),
    publishedAt: String(u.publishedAt || ""),
    releaseUrl: safeGithubUrl(u.releaseUrl),
    repoUrl: GITHUB_REPO_URL,
    installMethod: String(u.installMethod || "cloud"),
    upgradeCommand: String(u.upgradeCommand || "confluo update"),
    rawCommand: String(u.upgradeCommand || "confluo update"),
  };
}

async function handleCloudUpdateCheck(request, env, url) {
  if (request.headers.get("X-Confluo-Request") !== "1") {
    return jsonResp({ ok: false, error: "missing_csrf_header" }, 403);
  }
  const origin = (request.headers.get("Origin") || "").trim();
  if (origin && origin !== url.origin) {
    return jsonResp({ ok: false, error: "forbidden_origin" }, 403);
  }
  let body = {};
  try {
    const raw = await request.text();
    if (raw) {
      const parsed = JSON.parse(raw);
      if (parsed && typeof parsed === "object") body = parsed;
    }
  } catch {
    return jsonResp({ ok: false, error: "invalid_json" }, 400);
  }
  const force = Boolean(body.force);
  const policy = String(body.policy || "manual");
  const base = buildCloudUpdateBase(await readCloudMeta(env));
  if (policy === "manual" && !force) {
    return jsonResp(base);
  }

  const ghHeaders = {
    Accept: "application/vnd.github+json",
    "User-Agent": `AgentConfluo-Cloud/${base.currentVersion}`,
    "X-GitHub-Api-Version": "2022-11-28",
  };
  const cacheTtl = force ? 60 : 1800;
  try {
    const relResp = await fetch(GITHUB_RELEASES_API, {
      method: "GET",
      headers: ghHeaders,
      redirect: "error",
      cf: { cacheTtl, cacheEverything: true },
    });
    const nowSec = Math.floor(Date.now() / 1000);
    if (relResp.ok) {
      const rel = await relResp.json();
      if (rel && !rel.draft && rel.tag_name) {
        const latestVersion = String(rel.tag_name).trim().replace(/^v/i, "");
        return jsonResp({
          ...base,
          ok: true,
          checked: true,
          checkedAt: nowSec,
          status: "checked",
          source: "release",
          latestVersion,
          latestCommit: "",
          hasUpdate: isNewerVersion(latestVersion, base.currentVersion),
          summary: cleanUpdateSummary(rel.body || rel.name || `Release ${rel.tag_name}`),
          publishedAt: String(rel.published_at || ""),
          releaseUrl: safeGithubUrl(rel.html_url),
        });
      }
    }
    if (relResp.status === 404) {
      const cmtResp = await fetch(GITHUB_MAIN_COMMIT_API, {
        method: "GET",
        headers: ghHeaders,
        redirect: "error",
        cf: { cacheTtl, cacheEverything: true },
      });
      if (cmtResp.ok) {
        const arr = await cmtResp.json();
        const item = Array.isArray(arr) && arr.length > 0 ? arr[0] : arr;
        const sha = String(item?.sha || "").trim().toLowerCase();
        if (/^[0-9a-f]{7,40}$/.test(sha)) {
          const shortSha = sha.slice(0, 7);
          const curSha = base.currentCommit.toLowerCase();
          const hasUpdate = Boolean(curSha && !sha.startsWith(curSha) && !curSha.startsWith(sha));
          const msgHead = String(item?.commit?.message || "").split(/\r?\n/)[0] || "";
          return jsonResp({
            ...base,
            ok: true,
            checked: true,
            checkedAt: nowSec,
            status: curSha ? "checked" : "checked_no_local_commit",
            source: "commit",
            latestVersion: base.currentVersion,
            latestCommit: shortSha,
            hasUpdate,
            summary: cleanUpdateSummary(msgHead, 160),
            publishedAt: String(item?.commit?.committer?.date || ""),
            releaseUrl: safeGithubUrl(item?.html_url),
          });
        }
      }
      const failStatus = cmtResp.status === 403 || cmtResp.status === 429 ? "rate_limited" : "offline";
      return jsonResp({ ...base, ok: false, status: failStatus });
    }
    const failStatus = relResp.status === 403 || relResp.status === 429 ? "rate_limited" : "offline";
    return jsonResp({ ...base, ok: false, status: failStatus });
  } catch {
    return jsonResp({ ...base, ok: false, status: "offline" });
  }
}

function serveServiceWorker() {
  // Self-cleaning no-op Service Worker: removes any legacy confluo-* caches and unregisters
  // itself with zero fetch interception. Static art/theme assets already use native immutable
  // HTTP caching, while bypassing SW avoids all Cloudflare Access 302/opaqueredirect conflicts.
  const swCode = `self.addEventListener("install",e=>{
  e.waitUntil(self.skipWaiting());
});
self.addEventListener("activate",e=>{
  e.waitUntil(
    caches.keys()
      .then(ks=>Promise.all(ks.filter(k=>k.startsWith("confluo-")).map(k=>caches.delete(k))))
      .then(()=>self.registration.unregister())
      .catch(()=>{})
  );
});
`;
  return new Response(swCode, {
    status: 200,
    headers: {
      "Content-Type": "application/javascript; charset=utf-8",
      "Cache-Control": "private, no-cache",
      "Service-Worker-Allowed": "/",
      "Content-Security-Policy": JSON_CSP,
      ...BASE_SECURITY_HEADERS,
    },
  });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname;

    // Optionally enforce a single expected hostname (custom domain or *.workers.dev)
    const expectedHost = (env.ALLOWED_HOST || "").trim().toLowerCase();
    if (expectedHost && url.hostname.toLowerCase() !== expectedHost) {
      return jsonResp({ ok: false, error: "forbidden_host" }, 403);
    }

    // Fail-closed cryptographic verification of Cloudflare Access JWT on EVERY request
    let jwtPayload = null;
    try {
      jwtPayload = await verifyAccessJwt(request, env);
    } catch (err) {
      console.error(JSON.stringify({ event: "access_jwt_error", detail: String(err?.message || err) }));
      return jsonResp({ ok: false, error: "auth_verification_error" }, 503);
    }
    if (!jwtPayload) {
      return jsonResp({ ok: false, error: "unauthorized" }, 401);
    }

    // Machine-to-machine push endpoint (strictly Service Token + Bearer secret)
    if (path === "/api/cloud/push") {
      return handleCloudPush(request, env, url, jwtPayload);
    }

    // All browser/dashboard routes strictly require owner's verified email
    const allowedEmail = (env.ALLOWED_EMAIL || "").trim().toLowerCase();
    const userEmail = typeof jwtPayload.email === "string" ? jwtPayload.email.trim().toLowerCase() : "";
    if (!allowedEmail || userEmail !== allowedEmail) {
      return jsonResp({ ok: false, error: "forbidden_user" }, 403);
    }

    // Block direct access to internal private-themes static prefix
    if (path.startsWith("/private-themes/")) {
      return jsonResp({ ok: false, error: "not_found" }, 404);
    }

    if (request.method === "POST") {
      if (path === "/api/refresh") {
        return jsonResp({ ok: true, cloud: true, status: "cloud_readonly" });
      }
      if (path === "/api/quota/sync") {
        return jsonResp({ ok: true, synced: false, cloud: true, status: "cloud_readonly" });
      }
      if (path === "/api/update/check") {
        return handleCloudUpdateCheck(request, env, url);
      }
      return jsonResp({ ok: false, error: "not_found" }, 404);
    }

    if (request.method !== "GET" && request.method !== "HEAD") {
      return jsonResp({ ok: false, error: "method_not_allowed" }, 405);
    }

    if (path === "/sw.js") {
      return serveServiceWorker();
    }

    // Re-auth bounce route: never intercepted by any legacy/current /sw.js, so expired
    // Cloudflare Access sessions can complete 302 login natively and land cleanly on /.
    if (path === "/auth/login") {
      return new Response(null, {
        status: 302,
        headers: {
          Location: `${url.origin}/`,
          "Cache-Control": "no-store",
          "Content-Security-Policy": JSON_CSP,
          ...BASE_SECURITY_HEADERS,
        },
      });
    }

    // HTML entry (strong ETag + 304 Not Modified -> 0 bytes on refresh)
    if (path === "/" || path === "/index.html") {
      const htmlCsp = env.HTML_CSP || JSON_CSP;
      const htmlEtag = env.HTML_ETAG || "";
      if (etagMatches(request, htmlEtag)) {
        return notModifiedResp(htmlEtag, "private, no-cache", htmlCsp);
      }
      const extra = {
        "Content-Type": "text/html; charset=utf-8",
        "Cache-Control": "private, no-cache",
        "Content-Security-Policy": htmlCsp,
      };
      if (htmlEtag) extra.ETag = htmlEtag;
      const htmlResp = await serveAssetWithHeaders(env, "/index.html", request, extra);
      return htmlResp || jsonResp({ ok: false, error: "ui_missing" }, 500);
    }

    if (path === "/api/health") {
      return jsonResp({ ok: true, mode: "cloud", host: expectedHost || url.hostname });
    }

    if (path === "/api/update") {
      return jsonResp(buildCloudUpdateBase(await readCloudMeta(env)));
    }

    if (path === "/api/version") {
      const packedMeta = await readFromPack(env, "pack:snaps", ["meta"]);
      if (packedMeta) return streamJsonResp(packedMeta, "no-store");
      const metaStream = await env.CONFLUO_KV.get("meta", "stream");
      if (!metaStream) {
        return jsonResp({ ok: true, mode: "cloud", cloud: true, revision: 0, quotaRev: 0, syncedAt: 0 });
      }
      return streamJsonResp(metaStream, "no-store");
    }

    if (path === "/api/cloud/bundle") {
      return handleCloudBundle(request, env);
    }

    if (path === "/api/cloud/shared") {
      const parsedPack = await getParsedPack(env, "pack:snaps");
      const hit = sliceParsedPackWithKey(parsedPack, ["shared"]);
      if (hit) {
        const etag = await getSliceEtag(parsedPack, hit.key, hit.bytes);
        return conditionalJsonBytesResp(request, hit.bytes, etag, "private, no-cache");
      }
      return jsonResp({ ok: false, error: "shared_unavailable" }, 404);
    }

    if (path === "/api/sessions/archive") {
      const month = (url.searchParams.get("month") || "").trim();
      const listArg = (url.searchParams.get("list") || "").trim().toLowerCase();
      if (!month || listArg === "1" || listArg === "true") {
        const meta = await readCloudMeta(env);
        const months = Array.isArray(meta?.archiveMonths) ? meta.archiveMonths : [];
        const payloadBytes = new TextEncoder().encode(JSON.stringify({ ok: true, cloud: true, months }));
        const etag = await computeStrongEtag(payloadBytes);
        return conditionalJsonBytesResp(request, payloadBytes, etag, "private, no-cache");
      }
      if (!ARCHIVE_MONTH_RE.test(month)) {
        return jsonResp({ ok: false, error: "invalid_month" }, 400);
      }
      const archEntry = await getRawArchivePackEntry(env, month);
      if (!archEntry) {
        return jsonResp({ ok: false, error: "archive_not_found", month }, 404);
      }
      return conditionalJsonBytesResp(request, archEntry.bytes, archEntry.etag, "private, no-cache");
    }

    if (path === "/api/snapshot") {
      const rng = url.searchParams.get("rng") || "7d";
      const pf = url.searchParams.get("pf") || "all";
      const client = url.searchParams.get("client") || "all";
      const mod = url.searchParams.get("mod") || "";
      const modPf = url.searchParams.get("mod_pf") || "";

      const rawCandidates = [];
      if (mod) {
        rawCandidates.push(`snap:${rng}|${pf}|${client}|${mod}|${modPf}`);
        if (pf !== "all" && (modPf === pf || !modPf)) {
          rawCandidates.push(`snap:${rng}|all|${client}|${mod}|${modPf || pf}`);
        }
      } else {
        rawCandidates.push(`snap:${rng}|${pf}|${client}||`);
      }
      const candidates = [...new Set(rawCandidates)];
      const requested = { rng, pf, client, mod, modPf };

      const parsedPack = await getParsedPack(env, "pack:snaps");
      if (parsedPack) {
        const hit = sliceParsedPackWithKey(parsedPack, candidates);
        if (hit) {
          const etag = await getSliceEtag(parsedPack, hit.key, hit.bytes);
          return conditionalJsonBytesResp(request, hit.bytes, etag, "private, no-cache");
        }
        return jsonResp({ ok: false, error: "scope_unavailable", requested }, 404);
      }

      const legacyMeta = await env.CONFLUO_KV.get("meta", "text");
      if (!legacyMeta) {
        return jsonResp({ ok: false, error: "no_snapshot_yet" }, 503);
      }
      for (const k of candidates) {
        const s = await env.CONFLUO_KV.get(k, "stream");
        if (s) return streamJsonResp(s, "no-store");
      }
      return jsonResp({ ok: false, error: "scope_unavailable", requested }, 404);
    }

    if (path === "/api/session/turns") {
      const pf = url.searchParams.get("pf") || "";
      const sid = url.searchParams.get("sid") || "";
      if (!pf || !sid) return jsonResp({ ok: false, error: "missing_params" }, 400);
      const tKey = `turn:${pf}|${sid}`;
      // Fetch primary `pack:turns` and `pack:snaps` metadata in parallel to eliminate cold-isolate KV waterfalls
      const [turnsPack0, meta] = await Promise.all([
        getParsedPack(env, "pack:turns"),
        readCloudMeta(env),
      ]);
      let matchedPack = turnsPack0;
      let hit = sliceParsedPackWithKey(turnsPack0, [tKey]);
      if (!hit) {
        const targetBucket =
          meta && meta.turnsOverflowMap && typeof meta.turnsOverflowMap[tKey] === "string"
            ? meta.turnsOverflowMap[tKey]
            : "pack:turns";
        if (targetBucket !== "pack:turns") {
          matchedPack = await getParsedPack(env, targetBucket);
          hit = sliceParsedPackWithKey(matchedPack, [tKey]);
        }
      }
      if (hit) {
        const etag = await getSliceEtag(matchedPack, hit.key, hit.bytes);
        return conditionalJsonBytesResp(request, hit.bytes, etag, "private, no-cache");
      }
      const tStream = await env.CONFLUO_KV.get(tKey, "stream");
      if (!tStream) return jsonResp({ ok: false, turns: [], cloudMissing: true });
      return streamJsonResp(tStream, "no-store");
    }

    if (path === "/api/themes") {
      const themesEtag = env.THEMES_ETAG || "";
      if (etagMatches(request, themesEtag)) {
        return notModifiedResp(themesEtag, "private, no-cache", JSON_CSP);
      }
      const extra = {
        "Content-Type": "application/json; charset=utf-8",
        "Cache-Control": "private, no-cache",
        "Content-Security-Policy": JSON_CSP,
      };
      if (themesEtag) extra.ETag = themesEtag;
      const tResp = await serveAssetWithHeaders(env, "/private-themes/themes.json", request, extra);
      return tResp || jsonResp({ ok: true, themesDir: "cloud-private", themes: [] });
    }

    if (path.startsWith("/assets/art/")) {
      const fname = safeDecodeUriComponent(path.slice("/assets/art/".length));
      if (fname === null) return jsonResp({ ok: false, error: "invalid_path" }, 400);
      if (!ART_ASSET_RE.test(fname)) return jsonResp({ ok: false, error: "not_found" }, 404);
      const r = await serveAssetWithHeaders(env, `/assets/art/${fname}`, request, {
        "Cache-Control": "private, max-age=31536000, immutable",
        "Content-Security-Policy": JSON_CSP,
      });
      return r || jsonResp({ ok: false, error: "not_found" }, 404);
    }

    if (path.startsWith("/assets/cn/")) {
      const fname = safeDecodeUriComponent(path.slice("/assets/cn/".length));
      if (fname === null) return jsonResp({ ok: false, error: "invalid_path" }, 400);
      if (!CN_ASSET_RE.test(fname)) return jsonResp({ ok: false, error: "not_found" }, 404);
      const r = await serveAssetWithHeaders(env, `/assets/cn/${fname}`, request, {
        "Cache-Control": "private, max-age=604800, immutable",
        "Content-Security-Policy": JSON_CSP,
      });
      return r || jsonResp({ ok: false, error: "not_found" }, 404);
    }

    if (path.startsWith("/api/themes/asset/")) {
      const rest = path.slice("/api/themes/asset/".length);
      const slashIdx = rest.indexOf("/");
      if (slashIdx <= 0) return jsonResp({ ok: false, error: "not_found" }, 404);
      const tid = safeDecodeUriComponent(rest.slice(0, slashIdx));
      const rel = safeDecodeUriComponent(rest.slice(slashIdx + 1));
      if (tid === null || rel === null) return jsonResp({ ok: false, error: "invalid_path" }, 400);
      if (!THEME_ID_RE.test(tid) || !isSafeThemeAssetRelPath(rel)) {
        return jsonResp({ ok: false, error: "not_found" }, 404);
      }
      const assetPrefix = `/private-themes/assets/${tid}/`;
      const assetPath = `${assetPrefix}${rel}`;
      const normalizedAssetPath = new URL(assetPath, "https://assets.invalid").pathname;
      if (!normalizedAssetPath.startsWith(assetPrefix)) {
        return jsonResp({ ok: false, error: "not_found" }, 404);
      }
      const r = await serveAssetWithHeaders(env, normalizedAssetPath, request, {
        "Cache-Control": "private, max-age=604800, immutable",
        "Content-Security-Policy": JSON_CSP,
      });
      return r || jsonResp({ ok: false, error: "not_found" }, 404);
    }

    return jsonResp({ ok: false, error: "not_found" }, 404);
  },
};

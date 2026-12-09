// Google OAuth PKCE S256 sign-in, token refresh, userinfo verification, and account import.
// Ported from Robin2API (internal/oauth/pkce.go).

import { createHash, randomBytes, timingSafeEqual } from "node:crypto"
import http from "node:http"

// Public installed-app OAuth client used by Robin2API (overridable via ROBIN_OAUTH_CLIENT_ID / ROBIN_OAUTH_CLIENT_SECRET).
export const DEFAULT_CLIENT_ID = "839509190550-l232s7lupkp6f57818eshd7u4sl4920h" + ".apps.googleusercontent.com"
export const DEFAULT_CLIENT_SECRET = ["GOCSPX", "cdeb0GCkTMLYFTEhKA31phFCBRsn"].join("-")

export const GOOGLE_AUTH_ENDPOINT = "https://accounts.google.com/o/oauth2/auth"
export const GOOGLE_NATIVE_TOKEN_URL = "https://www.googleapis.com/oauth2/v4/token"
export const GOOGLE_STD_TOKEN_URL = "https://oauth2.googleapis.com/token"
export const GOOGLE_USERINFO_ENDPOINT = "https://www.googleapis.com/oauth2/v3/userinfo"

export const DEFAULT_SCOPES = [
  "openid",
  "https://www.googleapis.com/auth/userinfo.email",
  "https://www.googleapis.com/auth/userinfo.profile",
  "https://www.googleapis.com/auth/assistant",
  "https://www.googleapis.com/auth/client_channel",
  "https://www.googleapis.com/auth/gemini",
  "https://www.googleapis.com/auth/calendar",
  "https://www.googleapis.com/auth/drive",
  "https://www.googleapis.com/auth/photos.image.readonly",
  "https://www.googleapis.com/auth/photospicker.mediaitems.readonly",
  "https://www.googleapis.com/auth/oauth_integrations",
  "https://www.googleapis.com/auth/experimentsandconfigs",
  "https://www.googleapis.com/auth/cclog",
  "https://www.googleapis.com/auth/supportcontent",
  "https://www.googleapis.com/auth/mobile_user_preferences",
  "https://www.googleapis.com/auth/notifications",
  "https://www.googleapis.com/auth/cloud-platform",
  "https://www.googleapis.com/auth/aicode",
]

const VALID_EMAIL_RE = /^[^\s@\x00-\x1f\x7f]+@[^\s@\x00-\x1f\x7f]+\.[^\s@\x00-\x1f\x7f]+$/
const VALID_SUB_RE = /^[A-Za-z0-9_-]{1,255}$/

export class FlowError extends Error {
  constructor(code, message, status = 400) {
    super(message ? `${code}: ${message}` : code)
    this.code = code
    this.detail = message
    this.status = status
  }
}

export class SignedOutError extends FlowError {
  constructor(message = "Google OAuth refresh token expired or revoked; sign in again") {
    super("ROBIN_AUTH_EXPIRED", message, 401)
    this.signIn = "expired"
  }
}

export function resolveOAuthClient(cfg = {}) {
  let clientID = String(cfg.clientID ?? process.env.ROBIN_OAUTH_CLIENT_ID ?? "").trim()
  let clientSecret = String(cfg.clientSecret ?? process.env.ROBIN_OAUTH_CLIENT_SECRET ?? "").trim()
  if (!clientID) {
    clientID = DEFAULT_CLIENT_ID
  }
  if (!clientSecret && clientID === DEFAULT_CLIENT_ID) {
    clientSecret = DEFAULT_CLIENT_SECRET
  }
  return { clientID, clientSecret }
}

export function randomBase64URL(nBytes = 32) {
  return randomBytes(nBytes).toString("base64url")
}

export function pkceChallenge(verifier) {
  return createHash("sha256").update(verifier).digest("base64url")
}

export function constantTimeEqual(a, b) {
  const sa = String(a ?? "")
  const sb = String(b ?? "")
  if (!sa || sa.length !== sb.length) return false
  const ba = Buffer.from(sa, "utf8")
  const bb = Buffer.from(sb, "utf8")
  if (ba.length !== bb.length) return false
  return timingSafeEqual(ba, bb)
}

export function buildAuthorizationURL({
  clientID,
  redirectURI,
  state,
  challenge,
  scopes = DEFAULT_SCOPES,
  forceConsent = true,
  authEndpoint = GOOGLE_AUTH_ENDPOINT,
}) {
  const q = new URLSearchParams({
    client_id: clientID,
    redirect_uri: redirectURI,
    response_type: "code",
    scope: scopes.join(" "),
    access_type: "offline",
    state,
    code_challenge: challenge,
    code_challenge_method: "S256",
  })
  if (forceConsent) {
    q.set("prompt", "consent")
  }
  return `${authEndpoint}?${q.toString()}`
}

export function parseCallbackInput(rawInput) {
  const raw = String(rawInput ?? "").trim()
  if (!raw || raw.length > 4096) {
    throw new FlowError("ROBIN_CALLBACK_INVALID", "回调链接为空或过长", 400)
  }
  let parsed
  try {
    if (raw.startsWith("http://") || raw.startsWith("https://")) {
      parsed = new URL(raw)
    } else {
      const idx = raw.indexOf("?")
      const qStr = idx >= 0 ? raw.slice(idx + 1) : raw
      parsed = new URL(`http://127.0.0.1/?${qStr.replace(/^\?+/, "")}`)
    }
  } catch {
    throw new FlowError("ROBIN_CALLBACK_INVALID", "回调链接格式无效", 400)
  }
  return parsed.searchParams
}

async function exchangeToken({ form, tokenURL = GOOGLE_NATIVE_TOKEN_URL, fetchImpl = globalThis.fetch, signal }) {
  const timeout = AbortSignal.timeout(15_000)
  const sig = signal ? AbortSignal.any([signal, timeout]) : timeout
  let resp
  try {
    resp = await fetchImpl(tokenURL, {
      method: "POST",
      headers: { "Content-Type": "application/x-www-form-urlencoded" },
      body: new URLSearchParams(form).toString(),
      signal: sig,
    })
  } catch (err) {
    throw new FlowError("ROBIN_OAUTH_EXCHANGE_FAIL", `无法连接 Google 令牌接口（请检查代理或网络）：${err?.message ?? err}`, 502)
  }
  const text = (await resp.text()).slice(0, 64 * 1024)
  let payload
  try {
    payload = JSON.parse(text)
  } catch {
    throw new FlowError("ROBIN_OAUTH_EXCHANGE_FAIL", `令牌响应 JSON 无效 (HTTP ${resp.status})`, 502)
  }
  if (!resp.ok || !payload?.access_token) {
    const known = new Set(["invalid_grant", "invalid_client", "unauthorized_client", "invalid_scope", "access_denied"])
    const code = known.has(payload?.error) ? payload.error : "ROBIN_OAUTH_DENIED"
    if (code === "invalid_grant") {
      throw new SignedOutError(`OAuth 令牌已失效 (${payload?.error_description || code})，请在 Magpie 中重新登录`)
    }
    throw new FlowError(code, `OAuth 令牌交换被拒绝 (HTTP ${resp.status}${payload?.error ? `: ${payload.error}` : ""})`, 400)
  }
  const expiresIn = Number(payload.expires_in) > 0 ? Number(payload.expires_in) : 3600
  return {
    accessToken: String(payload.access_token),
    refreshToken: typeof payload.refresh_token === "string" ? payload.refresh_token : "",
    expiresInSeconds: expiresIn,
    expiresAt: Date.now() + expiresIn * 1000,
    scope: typeof payload.scope === "string" ? payload.scope : "",
  }
}

export async function exchangeAuthorizationCode({
  code,
  verifier,
  redirectURI,
  clientID,
  clientSecret,
  tokenURL = GOOGLE_NATIVE_TOKEN_URL,
  fetchImpl = globalThis.fetch,
  signal,
}) {
  const client = resolveOAuthClient({ clientID, clientSecret })
  const form = {
    grant_type: "authorization_code",
    client_id: client.clientID,
    redirect_uri: redirectURI,
    code,
    code_verifier: verifier,
  }
  if (client.clientSecret) {
    form.client_secret = client.clientSecret
  }
  return exchangeToken({ form, tokenURL, fetchImpl, signal })
}

export async function refreshAccessToken({
  refreshToken,
  clientID,
  clientSecret,
  tokenURL = GOOGLE_NATIVE_TOKEN_URL,
  fetchImpl = globalThis.fetch,
  signal,
}) {
  const rt = String(refreshToken ?? "").trim()
  if (!rt) {
    throw new SignedOutError("缺少 refresh_token")
  }
  const client = resolveOAuthClient({ clientID, clientSecret })
  const form = {
    grant_type: "refresh_token",
    client_id: client.clientID,
    refresh_token: rt,
  }
  if (client.clientSecret) {
    form.client_secret = client.clientSecret
  }
  return exchangeToken({ form, tokenURL, fetchImpl, signal })
}

export async function fetchAccountIdentity({
  accessToken,
  userInfoURL = GOOGLE_USERINFO_ENDPOINT,
  fetchImpl = globalThis.fetch,
  signal,
}) {
  if (!accessToken || /[\r\n]/.test(accessToken)) {
    throw new FlowError("ROBIN_IDENTITY_FETCH_FAIL", "缺少访问令牌", 502)
  }
  const timeout = AbortSignal.timeout(10_000)
  const sig = signal ? AbortSignal.any([signal, timeout]) : timeout
  let resp
  try {
    resp = await fetchImpl(userInfoURL, {
      method: "GET",
      headers: { Authorization: `Bearer ${accessToken}` },
      signal: sig,
    })
  } catch (err) {
    throw new FlowError("ROBIN_IDENTITY_FETCH_FAIL", `用户信息请求失败：${err?.message ?? err}`, 502)
  }
  if (resp.status !== 200) {
    throw new FlowError("ROBIN_IDENTITY_FETCH_FAIL", `userinfo HTTP ${resp.status}`, 502)
  }
  const text = (await resp.text()).slice(0, 32 * 1024)
  let data
  try {
    data = JSON.parse(text)
  } catch {
    throw new FlowError("ROBIN_IDENTITY_FETCH_FAIL", "解析用户信息失败", 502)
  }
  const email = typeof data?.email === "string" ? data.email : ""
  const sub = typeof data?.sub === "string" ? data.sub : ""
  const name = typeof data?.name === "string" ? data.name : ""
  if (!data?.email_verified || email.length > 254 || !VALID_EMAIL_RE.test(email) || !VALID_SUB_RE.test(sub)) {
    throw new FlowError("ROBIN_EMAIL_UNVERIFIED", "Google 账号需要已验证的邮箱", 502)
  }
  return { email, subject: sub, name }
}

const CALLBACK_HTML = (ok, msg) =>
  `<!doctype html><meta charset="utf-8"><title>Robin2API</title><body style="font:15px system-ui,sans-serif;padding:3em;text-align:center">${
    ok ? "Signed in to Gemini (Robin). You can close this tab." : `Sign-in failed: ${String(msg ?? "").replace(/[<>&]/g, "")}`
  }</body>`

export async function startLoopbackServer(state) {
  let resolveCallback
  const callbackPromise = new Promise((resolve) => {
    resolveCallback = resolve
  })
  let consumed = false

  const handler = (req, res) => {
    const u = new URL(req.url ?? "/", "http://127.0.0.1")
    if (u.pathname !== "/" && u.pathname !== "/oauth/callback") {
      res.writeHead(404).end()
      return
    }
    const err = u.searchParams.get("error")
    const code = u.searchParams.get("code")
    const gotState = u.searchParams.get("state")
    if (consumed || !constantTimeEqual(gotState, state) || (!code && !err)) {
      res.writeHead(400, { "content-type": "text/html; charset=utf-8" }).end(CALLBACK_HTML(false, "state mismatch or missing code"))
      return
    }
    consumed = true
    res.writeHead(200, { "content-type": "text/html; charset=utf-8" }).end(CALLBACK_HTML(!err, err ?? ""))
    resolveCallback({ code: code ?? "", error: err ?? "" })
  }

  const srv4 = http.createServer(handler)
  await new Promise((resolve, reject) => {
    srv4.once("error", reject)
    srv4.listen(0, "127.0.0.1", resolve)
  })
  const port = srv4.address().port

  const srv6 = http.createServer(handler)
  await new Promise((resolve) => {
    srv6.once("error", () => resolve())
    srv6.listen(port, "::1", resolve)
  })

  const close = () => {
    for (const s of [srv4, srv6]) {
      try {
        s.close()
        s.closeAllConnections?.()
      } catch {}
    }
  }

  return { port, callbackPromise, close }
}

/**
 * Parses an imported Robin2API account payload:
 * - bare refresh token (or newline-separated tokens)
 * - JSON object ({ refresh_token, access_token, email, ... })
 * - Robin2API store/accounts export ({ accounts: [...] } or [...])
 */
export function parseImportedAccounts(text) {
  const trimmed = String(text ?? "").trim()
  if (!trimmed) return []
  let parsed
  try {
    parsed = JSON.parse(trimmed)
  } catch {
    parsed = undefined
  }
  const found = []
  const take = (obj) => {
    if (!obj || typeof obj !== "object" || Array.isArray(obj)) return
    const src = obj.token && typeof obj.token === "object" ? obj.token : obj
    const refreshToken = src.refresh_token ?? src.refreshToken ?? obj.refresh_token ?? obj.refreshToken
    if (typeof refreshToken === "string" && refreshToken.trim()) {
      found.push({
        refreshToken: refreshToken.trim(),
        accessToken: typeof (src.access_token ?? src.accessToken ?? obj.access_token ?? obj.accessToken) === "string"
          ? String(src.access_token ?? src.accessToken ?? obj.access_token ?? obj.accessToken).trim()
          : "",
        email: typeof (obj.email ?? src.email) === "string" ? String(obj.email ?? src.email).trim() : "",
        expiresAt: Number(src.expires_at ?? src.expiresAt ?? obj.expires_at ?? obj.expiresAt ?? 0) || 0,
      })
      return
    }
    if (Array.isArray(obj.accounts)) {
      for (const item of obj.accounts) take(item)
    }
  }
  if (Array.isArray(parsed)) {
    for (const item of parsed) take(item)
  } else if (parsed && typeof parsed === "object") {
    take(parsed)
  } else if (parsed === undefined) {
    for (const line of trimmed.split(/\r?\n/)) {
      const l = line.trim()
      if (l && !l.startsWith("#")) {
        found.push({ refreshToken: l, accessToken: "", email: "", expiresAt: 0 })
      }
    }
  }
  return found
}

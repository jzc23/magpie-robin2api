// Robin2API packaged as a Magpie & OpenCode provider plugin.
// Talks directly to Google Gemini (Robin) over HTTP/2 gRPC with OAuth PKCE sign-in,
// live tier & quota window discovery, text-fence tool calling, multimodal images,
// structured JSON output, and multi-turn prefix continuation caching.

import {
  GOOGLE_NATIVE_TOKEN_URL,
  GOOGLE_USERINFO_ENDPOINT,
  SignedOutError,
  buildAuthorizationURL,
  constantTimeEqual,
  exchangeAuthorizationCode,
  fetchAccountIdentity,
  parseCallbackInput,
  parseImportedAccounts,
  pkceChallenge,
  randomBase64URL,
  refreshAccessToken,
  resolveOAuthClient,
  startLoopbackServer,
} from "./src/oauth.mjs"
import { RobinRPCClient, formatMagpieUsage } from "./src/rpc.mjs"
import { ROBIN_ORIGIN } from "./src/robin-wire.mjs"
import { DEFAULT_UPLOAD_ORIGIN, MediaUploader } from "./src/media.mjs"
import { PrefixCache } from "./src/prefix-cache.mjs"
import { handleChatRequest, modelsForSubscription } from "./src/chat.mjs"

export const PROVIDER = "robin"
export const BASE = "https://robin.invalid/v1"
const NPM = "@ai-sdk/openai-compatible"
const WEBSITE = "https://gemini.google.com"
const ICON_DATA_URI =
  "data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCA2NCA2NCI+PGRlZnM+PGxpbmVhckdyYWRpZW50IGlkPSJnIiB4MT0iMCUiIHkxPSIwJSIgeDI9IjEwMCUiIHkyPSIxMDAlIj48c3RvcCBvZmZzZXQ9IjAlIiBzdG9wLWNvbG9yPSIjNDI4NUY0Ii8+PHN0b3Agb2Zmc2V0PSI1MCUiIHN0b3AtY29sb3I9IiM5QjcyQ0IiLz48c3RvcCBvZmZzZXQ9IjEwMCUiIHN0b3AtY29sb3I9IiNEMTY1NzAiLz48L2xpbmVhckdyYWRpZW50PjwvZGVmcz48cGF0aCBmaWxsPSJ1cmwoI2cpIiBkPSJNMzIgNEMzNS4yIDIwLjQgNDMuNiAyOC44IDYwIDMyQzQzLjYgMzUuMiAzNS4yIDQzLjYgMzIgNjBDMjguOCA0My42IDIwLjQgMzUuMiA0IDMyQzIwLjQgMjguOCAyOC44IDIwLjQgMzIgNFoiLz48L3N2Zz4="

const OPT_DISABLE_PREFIX_CACHE = "disable-prefix-cache"
const OPT_ALL_MODELS = "all-models"
const OPT_NATIVE_SEARCH = "native-search"

const SIGN_IN_TIMEOUT_MS = 10 * 60 * 1000
const SUB_TTL_MS = 10 * 60 * 1000
const TOKEN_REFRESH_MARGIN_MS = 90_000
const SESSION_HEADER = "x-magpie-session"

export function accountStateOf(auth) {
  if (!auth || auth.type !== "oauth") return null
  const refresh = typeof auth.refresh === "string" ? auth.refresh.trim() : ""
  const access = typeof auth.access === "string" ? auth.access.trim() : ""
  if (!refresh && !access) return null
  return {
    refresh,
    access,
    expires: Number(auth.expires) || 0,
    accountId: typeof auth.accountId === "string" ? auth.accountId : "",
  }
}

export function createPlugin({
  client,
  magpie,
  origin = ROBIN_ORIGIN,
  uploadOrigin = DEFAULT_UPLOAD_ORIGIN,
  tokenURL = GOOGLE_NATIVE_TOKEN_URL,
  userInfoURL = GOOGLE_USERINFO_ENDPOINT,
  fetchImpl = globalThis.fetch,
  connect,
  lookupImpl,
  signInTimeoutMs = SIGN_IN_TIMEOUT_MS,
  keepaliveMs = 15_000,
} = {}) {
  const rpcClient = new RobinRPCClient({ origin, connect })
  const uploader = new MediaUploader({ origin: uploadOrigin, fetchImpl })
  const prefixCache = new PrefixCache()

  const tokenCache = new Map() // accountKey -> { accessToken, refreshToken, expiresAt }
  const refreshInFlight = new Map() // accountKey -> Promise<string>
  const subscriptionCache = new Map() // accountKey -> { sub, at }
  const passiveQuotaCache = new Map() // accountKey -> passiveQuota

  const keyFor = (s) => s.refresh || s.accountId || s.access

  const optionOn = (key) => {
    try {
      return magpie?.option?.(PROVIDER, key) === true
    } catch {
      return false
    }
  }

  async function ensureAccessToken(s, signal) {
    const k = keyFor(s)
    const cached = tokenCache.get(k)
    const curAccess = cached?.accessToken || s.access
    const curExpires = cached?.expiresAt ?? s.expires
    if (curAccess && (curExpires === 0 || curExpires - Date.now() > TOKEN_REFRESH_MARGIN_MS)) {
      return curAccess
    }
    const rt = cached?.refreshToken || s.refresh
    if (!rt) {
      throw new SignedOutError("缺少 refresh_token，请在 Magpie 中重新登录")
    }
    if (refreshInFlight.has(k)) {
      return refreshInFlight.get(k)
    }
    const task = (async () => {
      try {
        const fresh = await refreshAccessToken({
          refreshToken: rt,
          tokenURL,
          fetchImpl,
          signal,
        })
        const nextRT = fresh.refreshToken || rt
        tokenCache.set(k, {
          accessToken: fresh.accessToken,
          refreshToken: nextRT,
          expiresAt: fresh.expiresAt,
        })
        client?.auth
          ?.set?.({
            path: { id: PROVIDER },
            body: {
              type: "oauth",
              access: fresh.accessToken,
              refresh: nextRT,
              expires: fresh.expiresAt,
              accountId: s.accountId || undefined,
            },
          })
          ?.catch?.(() => {})
        return fresh.accessToken
      } finally {
        refreshInFlight.delete(k)
      }
    })()
    refreshInFlight.set(k, task)
    return task
  }

  async function finalizeSignIn({ accessToken, refreshToken, expiresAt, emailHint = "" }) {
    let tok = accessToken
    let rt = refreshToken
    let exp = expiresAt
    if (!tok) {
      const fresh = await refreshAccessToken({ refreshToken: rt, tokenURL, fetchImpl })
      tok = fresh.accessToken
      if (fresh.refreshToken) rt = fresh.refreshToken
      exp = fresh.expiresAt
    }

    let email = emailHint
    let displayName = emailHint
    if (!email) {
      const id = await fetchAccountIdentity({ accessToken: tok, userInfoURL, fetchImpl })
      email = id.email
      displayName = id.email
    }

    // Best-effort Terms acceptance & initial tier probe (bounded to 5s each so Magpie Web's
    // 30s pasted-callback wait never times out on slow optional RPCs).
    await rpcClient.acceptMainTerms(tok, "en", AbortSignal.timeout(5_000)).catch(() => {})
    try {
      const sub = await rpcClient.fetchSubscription(tok, AbortSignal.timeout(5_000))
      subscriptionCache.set(rt || email || tok, { sub, at: Date.now() })
    } catch {}

    tokenCache.set(rt || email || tok, { accessToken: tok, refreshToken: rt, expiresAt: exp })
    return {
      type: "success",
      access: tok,
      refresh: rt,
      expires: exp,
      accountId: email,
      name: displayName,
    }
  }

  async function getSubscription(s, { refresh = false, signal } = {}) {
    const k = keyFor(s)
    const hit = subscriptionCache.get(k)
    if (!refresh && hit && Date.now() - hit.at < SUB_TTL_MS) return hit.sub
    const tok = await ensureAccessToken(s, signal)
    const sub = await rpcClient.fetchSubscription(tok, signal)
    subscriptionCache.set(k, { sub, at: Date.now() })
    return sub
  }

  return {
    async "chat.headers"(input, output) {
      if (input?.model?.providerID !== PROVIDER && input?.provider?.info?.id !== PROVIDER) return
      const s = String(input?.sessionID ?? "").trim()
      if (s && !/^magpie-[0-9a-f]{24}$/.test(s)) {
        output.headers[SESSION_HEADER] = s.slice(0, 128)
      }
    },

    async config(cfg) {
      cfg.provider ??= {}
      const existing = cfg.provider[PROVIDER] ?? {}
      cfg.provider[PROVIDER] = {
        name: "Gemini (Robin)",
        npm: NPM,
        api: BASE,
        website: WEBSITE,
        ...existing,
        models: { ...modelsForSubscription(null, { allModels: true }), ...(existing.models ?? {}) },
      }
    },

    provider: {
      id: PROVIDER,
      async models(_provider, { auth, refresh } = {}) {
        const s = accountStateOf(auth)
        const allModels = optionOn(OPT_ALL_MODELS)
        if (!s) return modelsForSubscription(null, { allModels: true })
        if (allModels) return modelsForSubscription(null, { allModels: true })
        try {
          const sub = await getSubscription(s, { refresh: refresh === true })
          return modelsForSubscription(sub, { allModels: false })
        } catch (err) {
          if (err instanceof SignedOutError) {
            throw Object.assign(err, { signIn: "expired" })
          }
          const fallback = modelsForSubscription(null, { allModels: true })
          fallback[Symbol.for("magpie.fellBack")] = true
          return fallback
        }
      },
    },

    auth: {
      provider: PROVIDER,
      icon: ICON_DATA_URI,
      maxConcurrency: 2,
      options: [
        {
          key: OPT_ALL_MODELS,
          label: "Expose all Robin models",
          description: "Show gemini-neon and gemini-carbon even on accounts whose subscription tier normally hides them.",
          labels: { zh: "显示全部 Robin 模型" },
          descriptions: { zh: "忽略账号订阅档位过滤，强制暴露 gemini-neon 与 gemini-carbon 等全部模型。" },
          filtersModels: true,
        },
        {
          key: OPT_DISABLE_PREFIX_CACHE,
          label: "Disable prefix continuation cache",
          description: "Send the full conversation history on every turn instead of reusing Robin's multi-turn continuation cursor.",
          labels: { zh: "关闭多轮前缀缓存" },
          descriptions: { zh: "关闭 Robin 1014 续聊游标复用，每轮请求均发送完整对话历史。" },
        },
        {
          key: OPT_NATIVE_SEARCH,
          label: "Enable Robin native search",
          description: "Allow Robin's built-in Google Search channel on text-only turns (cannot be combined with image attachments).",
          labels: { zh: "启用 Robin 原生搜索" },
          descriptions: { zh: "在纯文本轮次允许开启 Robin 内置搜索通道（含图片附件时自动关闭）。" },
        },
      ],
      methods: [
        {
          type: "oauth",
          label: "Sign in with Google (Browser OAuth, supports Web callback paste)",
          labels: {
            zh: "使用 Google 账号登录（浏览器自动回调 / 支持 Web 端粘贴回调）",
            "zh-TW": "使用 Google 帳號登入（瀏覽器自動回呼 / 支援 Web 端貼上回呼）",
          },
          async authorize() {
            const { clientID, clientSecret } = resolveOAuthClient()
            const verifier = randomBase64URL(32)
            const challenge = pkceChallenge(verifier)
            const state = randomBase64URL(32)
            const { port, callbackPromise, close } = await startLoopbackServer(state)
            const redirectURI = `http://127.0.0.1:${port}`
            const url = buildAuthorizationURL({ clientID, redirectURI, state, challenge, forceConsent: true })
            return {
              url,
              instructions:
                "Open the Google sign-in link in your browser. Locally it completes automatically; on Magpie Web / Docker / remote servers, copy the final http://127.0.0.1:... address from the browser and paste it into the callback box below. (本地登录会自动完成；若通过 Magpie Web / 远程服务器访问，授权后浏览器跳转到无法访问的 http://127.0.0.1:... 页面时，请复制完整地址栏链接粘贴到下方回调输入框即可完成登录。)",
              method: "auto",
              async callback() {
                let timer
                try {
                  const cb = await Promise.race([
                    callbackPromise,
                    new Promise((resolve) => {
                      timer = setTimeout(() => resolve(null), signInTimeoutMs)
                      timer.unref?.()
                    }),
                  ])
                  if (!cb) return { type: "failed", error: "授权超时，请重试" }
                  if (cb.error) return { type: "failed", error: `Google 拒绝了授权：${cb.error}` }
                  const tokens = await exchangeAuthorizationCode({
                    code: cb.code,
                    verifier,
                    redirectURI,
                    clientID,
                    clientSecret,
                    tokenURL,
                    fetchImpl,
                  })
                  if (!tokens.refreshToken) {
                    return { type: "failed", error: "Google 未返回 refresh_token，请撤销应用授权后重试" }
                  }
                  return await finalizeSignIn(tokens)
                } catch (err) {
                  return { type: "failed", error: err?.message ?? String(err) }
                } finally {
                  clearTimeout(timer)
                  close()
                }
              },
            }
          },
        },
        {
          type: "oauth",
          label: "Sign in with Google (Magpie Web / Manual callback URL paste)",
          labels: {
            zh: "使用 Google 账号登录（Magpie Web / 无头环境手动粘贴回调链接）",
            "zh-TW": "使用 Google 帳號登入（Magpie Web / 無頭環境手動貼上回呼連結）",
          },
          async authorize() {
            const { clientID, clientSecret } = resolveOAuthClient()
            const verifier = randomBase64URL(32)
            const challenge = pkceChallenge(verifier)
            const state = randomBase64URL(32)
            const redirectURI = "http://127.0.0.1:18765"
            const url = buildAuthorizationURL({ clientID, redirectURI, state, challenge, forceConsent: true })
            return {
              url,
              instructions:
                "Open the Google sign-in link in your browser. After approving, your browser will jump to http://127.0.0.1:18765/?... (the page failing to load is expected). Copy the entire URL from the address bar and paste it below. (在浏览器打开上方链接完成 Google 授权，跳转至无法访问的 http://127.0.0.1:18765/?... 页面属正常现象，复制完整地址栏链接粘贴到下方提交即可。)",
              method: "code",
              async callback(rawInput = "") {
                try {
                  const q = parseCallbackInput(rawInput)
                  if (!constantTimeEqual(q.get("state"), state)) {
                    return { type: "failed", error: "ROBIN_OAUTH_STATE_MISMATCH: state 参数与当前授权会话不匹配" }
                  }
                  if (q.has("error")) {
                    return { type: "failed", error: `用户取消了 Google 授权 (${q.get("error")})` }
                  }
                  const code = String(q.get("code") ?? "").trim()
                  if (!code) {
                    return { type: "failed", error: "回调链接缺少 code 参数" }
                  }
                  const tokens = await exchangeAuthorizationCode({
                    code,
                    verifier,
                    redirectURI,
                    clientID,
                    clientSecret,
                    tokenURL,
                    fetchImpl,
                  })
                  if (!tokens.refreshToken) {
                    return { type: "failed", error: "Google 未返回 refresh_token" }
                  }
                  return await finalizeSignIn(tokens)
                } catch (err) {
                  return { type: "failed", error: err?.message ?? String(err) }
                }
              },
            }
          },
        },
        {
          type: "oauth",
          label: "Import account (Refresh token or Robin2API JSON)",
          labels: {
            zh: "导入已有账号（Google Refresh Token 或 Robin2API JSON）",
            "zh-TW": "匯入既有帳號（Google Refresh Token 或 Robin2API JSON）",
          },
          prompts: [
            {
              type: "text",
              key: "account",
              message: "Paste a Google refresh_token or Robin2API account JSON",
              messages: {
                zh: "粘贴 Google refresh_token，或 Robin2API 的账号 JSON",
                "zh-TW": "貼上 Google refresh_token，或 Robin2API 的帳號 JSON",
              },
              placeholder: "1//0g... or {\"refresh_token\":\"...\"}",
            },
          ],
          async authorize(inputs = {}) {
            const found = parseImportedAccounts(inputs.account)
            if (found.length === 0) {
              return {
                url: "",
                instructions: "",
                method: "auto",
                callback: async () => ({ type: "failed", error: "未在输入内容中找到有效的 refresh_token" }),
              }
            }
            const first = found[0]
            return {
              url: "",
              instructions: "正在向 Google 验证账号并探测订阅档位…",
              method: "auto",
              async callback() {
                try {
                  return await finalizeSignIn({
                    accessToken: first.accessToken,
                    refreshToken: first.refreshToken,
                    expiresAt: first.expiresAt,
                    emailHint: first.email,
                  })
                } catch (err) {
                  return { type: "failed", error: err?.message ?? String(err) }
                }
              },
            }
          },
        },
      ],

      async loader(getAuth) {
        if (!accountStateOf(await getAuth())) return {}
        return {
          baseURL: BASE,
          apiKey: "robin2api",
          async fetch(input, init = {}) {
            const request = input instanceof Request ? new Request(input, init) : null
            const url = new URL(request ? request.url : String(input))
            const method = (request ? request.method : init.method ?? "GET").toUpperCase()
            const headers = new Headers(request ? request.headers : init.headers ?? undefined)
            const signal = request ? request.signal : init.signal
            const bodyText = request
              ? await request.text()
              : typeof init.body === "string"
                ? init.body
                : init.body
                  ? await new Response(init.body).text()
                  : ""

            const s = accountStateOf(await getAuth())
            if (!s) {
              return new Response(
                JSON.stringify({ error: { message: "not signed in to Robin", type: "authentication_error" } }),
                { status: 401, headers: { "Content-Type": "application/json; charset=utf-8" } },
              )
            }
            const accountKey = keyFor(s)
            return handleChatRequest({
              url,
              method,
              headers,
              bodyText,
              signal,
              accountID: accountKey,
              getAccessToken: (sig) => ensureAccessToken(s, sig),
              rpcClient,
              uploader,
              prefixCache,
              prefixEnabled: !optionOn(OPT_DISABLE_PREFIX_CACHE),
              nativeSearchDefault: optionOn(OPT_NATIVE_SEARCH),
              origin,
              connect,
              onPassiveQuota: (pq) => passiveQuotaCache.set(accountKey, pq),
              fetchImpl,
              lookupImpl,
              keepaliveMs,
            })
          },
        }
      },

      async usage(getAuth) {
        const s = accountStateOf(await getAuth())
        if (!s) return { error: "未登录 Robin 账号", signIn: "kept" }
        const k = keyFor(s)
        let tok
        try {
          tok = await ensureAccessToken(s)
        } catch (err) {
          if (err instanceof SignedOutError) return { error: err.message, signIn: "expired" }
          return { error: err?.message ?? String(err), signIn: "kept" }
        }
        const [subRes, quotaRes] = await Promise.allSettled([
          rpcClient.fetchSubscription(tok),
          rpcClient.fetchUsageInfo(tok),
        ])
        if (subRes.status === "rejected" && quotaRes.status === "rejected") {
          const err = quotaRes.reason ?? subRes.reason
          const expired = err?.status === 401
          return { error: err?.message ?? String(err), signIn: expired ? "expired" : "kept" }
        }
        const subscription = subRes.status === "fulfilled" ? subRes.value : subscriptionCache.get(k)?.sub ?? null
        if (subRes.status === "fulfilled") {
          subscriptionCache.set(k, { sub: subRes.value, at: Date.now() })
        }
        const quota = quotaRes.status === "fulfilled" ? quotaRes.value : null
        const passiveQuota = passiveQuotaCache.get(k) ?? null
        return formatMagpieUsage({ subscription, quota, passiveQuota })
      },
    },
  }
}

export async function RobinAuthPlugin({ client, magpie } = {}) {
  return createPlugin({ client, magpie })
}

export const _internal = {
  createPlugin,
  accountStateOf,
  PROVIDER,
  BASE,
}

import { afterAll, beforeAll, describe, expect, test } from "bun:test"
import http2 from "node:http2"
import { readFileSync } from "node:fs"
import { join } from "node:path"
import {
  WIRE_BYTES,
  WIRE_FIXED32,
  concatBytes,
  encodeVarint,
  fieldBytes,
  fieldString,
  fieldVarint,
  findOne,
  parseProto,
} from "../src/proto.mjs"
import { StreamFrameDecoder, frameGRPC } from "../src/grpc.mjs"
import {
  RPC_ACCEPT_TERMS,
  RPC_GET_TERMS_VERSION,
  RPC_GET_USAGE_INFO,
  RPC_GET_USER_STATUS,
  RPC_PROCESS_QUERY,
} from "../src/robin-wire.mjs"
import { BASE, PROVIDER, createPlugin } from "../index.mjs"
import * as opencode1 from "../opencode.mjs"
import opencode2 from "../opencode2.mjs"

function fieldFixed32Float(num, val) {
  const b = new Uint8Array(4)
  new DataView(b.buffer).setFloat32(0, val, true)
  return concatBytes(encodeVarint((BigInt(num) << 3n) | BigInt(WIRE_FIXED32)), b)
}

function makeGenerateFrame({ text, convID = "conv_1", mode = 3, completed = true, downgrade = null }) {
  const modelResp = concatBytes(fieldString(1, "resp_1"), fieldBytes(2, fieldString(1, text)))
  const ids = concatBytes(fieldString(1, convID), fieldString(2, "req_1"))
  const parts = [
    fieldBytes(1, modelResp),
    fieldBytes(2, ids),
    fieldVarint(9, completed ? 1 : 0),
    fieldVarint(41, mode),
  ]
  if (downgrade !== null) parts.push(fieldVarint(31, downgrade))
  return frameGRPC(fieldBytes(1003, fieldBytes(1, concatBytes(...parts))))
}

function makeContinuationFrame(convID, tok = [9, 8, 7]) {
  const raw = concatBytes(fieldString(1, convID), fieldBytes(2, new Uint8Array(tok)))
  return frameGRPC(fieldBytes(1014, fieldBytes(1, raw)))
}

let server
let origin
let mockBehavior = {}
const observedQueries = []

beforeAll(async () => {
  server = http2.createServer()
  server.on("stream", (stream, headers) => {
    const path = headers[":path"]
    const chunks = []
    stream.on("data", (c) => chunks.push(c))
    stream.on("end", () => {
      const reqBody = Buffer.concat(chunks)
      if (path === RPC_GET_USER_STATUS) {
        const tierCode = mockBehavior.tierCode ?? 2 // pro
        const body = frameGRPC(concatBytes(fieldVarint(21, tierCode), fieldVarint(29, 0)))
        stream.respond({ ":status": 200, "content-type": "application/grpc" })
        stream.end(Buffer.from(body))
        return
      }
      if (path === RPC_GET_USAGE_INFO) {
        const resetSec = Math.floor(Date.now() / 1000) + 7200
        const row = concatBytes(
          fieldBytes(1, fieldVarint(1, resetSec)),
          fieldFixed32Float(2, 0.25),
          fieldString(3, "Pro Weekly"),
        )
        const payload = fieldBytes(3, concatBytes(fieldVarint(1, 1), fieldBytes(2, row)))
        stream.respond({ ":status": 200, "content-type": "application/grpc" })
        stream.end(Buffer.from(frameGRPC(payload)))
        return
      }
      if (path === RPC_GET_TERMS_VERSION) {
        stream.respond({ ":status": 200, "content-type": "application/grpc" })
        stream.end(Buffer.from(frameGRPC(fieldVarint(1, 7))))
        return
      }
      if (path === RPC_ACCEPT_TERMS) {
        stream.respond({ ":status": 200, "content-type": "application/grpc" })
        stream.end(Buffer.from(frameGRPC(new Uint8Array(0))))
        return
      }
      if (path === RPC_PROCESS_QUERY) {
        const dec = new StreamFrameDecoder()
        const frames = dec.feed(reqBody)
        dec.finish()
        const initFields = parseProto(findOne(parseProto(frames[0]), 1000, WIRE_BYTES).payload)
        const hasCont = Boolean(findOne(initFields, 6, WIRE_BYTES))
        const textMsg = new TextDecoder().decode(
          findOne(parseProto(findOne(parseProto(frames[1]), 1007, WIRE_BYTES).payload), 1, WIRE_BYTES).payload,
        )
        observedQueries.push({ hasCont, textMsg, auth: headers.authorization })

        if (mockBehavior.onQuery) {
          mockBehavior.onQuery(stream, { hasCont, textMsg })
          return
        }
        stream.respond({ ":status": 200, "content-type": "application/grpc", "grpc-status": "0" })
        stream.write(Buffer.from(makeContinuationFrame("conv_e2e")))
        stream.write(Buffer.from(makeGenerateFrame({ text: "Hello ", convID: "conv_e2e", completed: false })))
        stream.end(Buffer.from(makeGenerateFrame({ text: "Hello world!", convID: "conv_e2e", completed: true })))
        return
      }
      stream.respond({ ":status": 404 })
      stream.end()
    })
  })
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve))
  origin = `http://127.0.0.1:${server.address().port}`
})

afterAll(() => {
  server?.close()
})

function mockFetch() {
  return async (url, init = {}) => {
    const u = String(url)
    if (u.includes("/token")) {
      const form = new URLSearchParams(String(init.body ?? ""))
      if (form.get("refresh_token") === "expired_rt") {
        return Response.json({ error: "invalid_grant", error_description: "Token revoked" }, { status: 400 })
      }
      return Response.json({
        access_token: "ya29.mock_access",
        refresh_token: form.get("refresh_token") || "1//0gMOCK_RT",
        expires_in: 3600,
      })
    }
    if (u.includes("/userinfo")) {
      return Response.json({
        email: "tester@example.com",
        email_verified: true,
        sub: "sub_12345",
        name: "Tester",
      })
    }
    if (u.endsWith("/upload/")) {
      return new Response("", {
        status: 200,
        headers: {
          "x-goog-upload-status": "active",
          "x-goog-upload-url": "https://upload.invalid/upload/session1",
        },
      })
    }
    if (u.includes("/upload/session1")) {
      return new Response("blob_img_001", {
        status: 200,
        headers: { "x-goog-upload-status": "final" },
      })
    }
    return new Response("not found", { status: 404 })
  }
}

describe("magpie-robin2api plugin end-to-end", () => {
  test("passes OpenCode 1.x and OpenCode 2.x export contracts", async () => {
    const pkg = JSON.parse(readFileSync(join(import.meta.dir, "..", "package.json"), "utf8"))
    expect(pkg.main).toBe("./opencode.mjs")
    expect(pkg.exports["."]).toBe("./opencode2.mjs")

    // OpenCode 1.x: only functions exported from opencode.mjs
    for (const [k, v] of Object.entries(opencode1)) {
      expect(typeof v).toBe("function")
      expect(k).toBe("RobinAuthPlugin")
    }
    const hooks = await opencode1.RobinAuthPlugin({})
    expect(hooks.auth.provider).toBe(PROVIDER)
    expect(hooks.auth.methods.length).toBeGreaterThanOrEqual(2)
    expect(typeof hooks.auth.loader).toBe("function")
    expect(typeof hooks.auth.usage).toBe("function")
    const cfg = { provider: {} }
    await hooks.config(cfg)
    expect(cfg.provider[PROVIDER].npm).toBe("@ai-sdk/openai-compatible")
    expect(Object.keys(cfg.provider[PROVIDER].models)).toContain("gemini-neon")

    // OpenCode 2.x: default export has { id, setup }
    expect(opencode2.id).toBe("magpie-robin2api")
    expect(typeof opencode2.setup).toBe("function")
  })

  test("manual OAuth PKCE callback paste flow signs in, accepts terms, and probes tier", async () => {
    mockBehavior = { tierCode: 2 }
    const plugin = createPlugin({
      origin,
      tokenURL: "https://oauth.invalid/token",
      userInfoURL: "https://oauth.invalid/userinfo",
      fetchImpl: mockFetch(),
    })
    const manual = plugin.auth.methods[1]
    const authStep = await manual.authorize()
    expect(authStep.method).toBe("code")
    const authUrl = new URL(authStep.url)
    const state = authUrl.searchParams.get("state")
    expect(authUrl.searchParams.get("code_challenge_method")).toBe("S256")

    const res = await authStep.callback(`http://127.0.0.1:18765/?code=good_code&state=${state}`)
    expect(res.type).toBe("success")
    expect(res.accountId).toBe("tester@example.com")
    expect(res.refresh).toBe("1//0gMOCK_RT")
    expect(res.access).toBe("ya29.mock_access")
  })

  test("Magpie Web loopback paste-callback flow completes Method 1 cleanly", async () => {
    mockBehavior = { tierCode: 2 }
    const plugin = createPlugin({
      origin,
      tokenURL: "https://oauth.invalid/token",
      userInfoURL: "https://oauth.invalid/userinfo",
      fetchImpl: mockFetch(),
    })
    const autoMethod = plugin.auth.methods[0]
    expect(autoMethod.labels?.zh).toBeTruthy()
    const authStep = await autoMethod.authorize()
    expect(authStep.method).toBe("auto")
    const authUrl = new URL(authStep.url)
    const redirectUri = authUrl.searchParams.get("redirect_uri")
    const state = authUrl.searchParams.get("state")
    // Verify redirect_uri matches Magpie's PluginPastesCallback loopback detector
    const rUrl = new URL(redirectUri)
    expect(rUrl.protocol).toBe("http:")
    expect(rUrl.hostname).toBe("127.0.0.1")
    expect(Number(rUrl.port)).toBeGreaterThan(0)

    const finishPromise = authStep.callback()
    // Simulate Magpie Web forwarding the user's pasted callback URL locally
    const cbResp = await fetch(`${redirectUri}/?code=web_pasted_code&state=${state}`)
    expect(cbResp.status).toBe(200)
    const res = await finishPromise
    expect(res.type).toBe("success")
    expect(res.accountId).toBe("tester@example.com")
    expect(res.refresh).toBe("1//0gMOCK_RT")
  })

  test("provider.models filters by subscription tier and respects all-models switch", async () => {
    const opts = { "all-models": false }
    const magpie = { option: (_p, k) => opts[k] === true }
    const plugin = createPlugin({
      origin,
      tokenURL: "https://oauth.invalid/token",
      userInfoURL: "https://oauth.invalid/userinfo",
      fetchImpl: mockFetch(),
      magpie,
    })

    // Free tier hides gemini-neon and gemini-carbon
    mockBehavior = { tierCode: 1 }
    const freeModels = await plugin.provider.models({}, {
      auth: { type: "oauth", access: "ya29.a", refresh: "rt_free", expires: Date.now() + 600_000 },
      refresh: true,
    })
    expect(Object.keys(freeModels)).not.toContain("gemini-neon")
    expect(Object.keys(freeModels)).not.toContain("gemini-carbon")
    expect(Object.keys(freeModels)).toContain("gemini-hydrogen")

    // Pro tier exposes all 5 models
    mockBehavior = { tierCode: 2 }
    const proModels = await plugin.provider.models({}, {
      auth: { type: "oauth", access: "ya29.b", refresh: "rt_pro", expires: Date.now() + 600_000 },
      refresh: true,
    })
    expect(Object.keys(proModels)).toContain("gemini-neon")
    expect(Object.keys(proModels)).toContain("gemini-carbon")

    // all-models switch overrides free tier
    opts["all-models"] = true
    const all = await plugin.provider.models({}, {
      auth: { type: "oauth", access: "ya29.a", refresh: "rt_free", expires: Date.now() + 600_000 },
      refresh: true,
    })
    expect(Object.keys(all)).toContain("gemini-neon")
    expect(Object.keys(all)).toContain("gemini-carbon")
  })

  test("auth.usage returns plan and live quota windows", async () => {
    mockBehavior = { tierCode: 2 }
    const plugin = createPlugin({
      origin,
      tokenURL: "https://oauth.invalid/token",
      fetchImpl: mockFetch(),
    })
    const u = await plugin.auth.usage(async () => ({
      type: "oauth",
      access: "ya29.live",
      refresh: "rt_usage",
      expires: Date.now() + 600_000,
    }))
    expect(u.plan).toBe("Google AI Pro")
    expect(u.signIn).toBe("kept")
    expect(u.windows.length).toBe(1)
    expect(u.windows[0].name).toBe("Pro Weekly")
    expect(u.windows[0].used).toBe(25)
  })

  test("streaming SSE chat completions + multi-turn prefix continuation cache hit", async () => {
    observedQueries.length = 0
    mockBehavior = {}
    const plugin = createPlugin({
      origin,
      tokenURL: "https://oauth.invalid/token",
      fetchImpl: mockFetch(),
      keepaliveMs: 0,
    })
    const authObj = { type: "oauth", access: "ya29.chat", refresh: "rt_chat", expires: Date.now() + 600_000 }
    const loaded = await plugin.auth.loader(async () => authObj)

    // Turn 1 (streaming)
    const r1 = await loaded.fetch(`${BASE}/chat/completions`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "x-magpie-session": "sess_1" },
      body: JSON.stringify({
        model: "gemini-neon",
        stream: true,
        stream_options: { include_usage: true },
        messages: [{ role: "user", content: "Say hello" }],
      }),
    })
    expect(r1.status).toBe(200)
    const sseText = await r1.text()
    expect(sseText).toContain("Hello ")
    expect(sseText).toContain("world!")
    expect(sseText).toContain("data: [DONE]")
    expect(observedQueries[0].hasCont).toBe(false)

    // Turn 2 (non-streaming) hits prefix continuation cache!
    const r2 = await loaded.fetch(`${BASE}/chat/completions`, {
      method: "POST",
      headers: { "Content-Type": "application/json", "x-magpie-session": "sess_1" },
      body: JSON.stringify({
        model: "gemini-neon",
        stream: false,
        messages: [
          { role: "user", content: "Say hello" },
          { role: "assistant", content: "Hello world!" },
          { role: "user", content: "Follow up" },
        ],
      }),
    })
    expect(r2.status).toBe(200)
    expect(r2.headers.get("X-Robin-Prefix-Cache")).toBe("hit")
    expect(observedQueries[1].hasCont).toBe(true)
    expect(observedQueries[1].textMsg).toContain("Follow up")
    expect(observedQueries[1].textMsg).not.toContain("Say hello")
    const json2 = await r2.json()
    expect(json2.choices[0].message.content).toBe("Hello world!")
    expect(json2.usage.prompt_tokens_details.cached_tokens).toBeGreaterThan(0)
  })

  test("tool calling, image upload, quota 429, and expired refresh token handling", async () => {
    const plugin = createPlugin({
      origin,
      uploadOrigin: "https://upload.invalid",
      tokenURL: "https://oauth.invalid/token",
      fetchImpl: mockFetch(),
    })

    // 1. Tool calling extraction
    mockBehavior = {
      onQuery(stream) {
        stream.respond({ ":status": 200, "content-type": "application/grpc", "grpc-status": "0" })
        const reply = '```tool_call\n{"name":"ping","arguments":{"host":"1.1.1.1"}}\n```\n'
        stream.end(Buffer.from(makeGenerateFrame({ text: reply, mode: 3, completed: true })))
      },
    }
    const authObj = { type: "oauth", access: "ya29.tool", refresh: "rt_tool", expires: Date.now() + 600_000 }
    const loaded = await plugin.auth.loader(async () => authObj)
    const rTool = await loaded.fetch(`${BASE}/chat/completions`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        model: "gemini-neon",
        tools: [{ type: "function", function: { name: "ping", parameters: { type: "object", required: ["host"], properties: { host: { type: "string" } } } } }],
        messages: [{ role: "user", content: "ping 1.1.1.1" }],
      }),
    })
    expect(rTool.status).toBe(200)
    const jTool = await rTool.json()
    expect(jTool.choices[0].finish_reason).toBe("tool_calls")
    expect(jTool.choices[0].message.tool_calls[0].function.name).toBe("ping")

    // 2. Multimodal image data URI upload
    mockBehavior = {}
    const tinyPng = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0x00, 0x00]).toString("base64")
    const rImg = await loaded.fetch(`${BASE}/chat/completions`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        model: "gemini-neon",
        messages: [
          {
            role: "user",
            content: [
              { type: "text", text: "What is this?" },
              { type: "image_url", image_url: { url: `data:image/png;base64,${tinyPng}` } },
            ],
          },
        ],
      }),
    })
    expect(rImg.status).toBe(200)

    // 3. Quota depleted (DowngradeCode=2) returns HTTP 429
    mockBehavior = {
      onQuery(stream) {
        stream.respond({ ":status": 200, "content-type": "application/grpc", "grpc-status": "0" })
        stream.end(Buffer.from(makeGenerateFrame({ text: "", mode: 3, completed: true, downgrade: 2 })))
      },
    }
    const r429 = await loaded.fetch(`${BASE}/chat/completions`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ model: "gemini-neon", messages: [{ role: "user", content: "hi" }] }),
    })
    expect(r429.status).toBe(429)

    // 4. Expired refresh token surfaces signIn: "expired"
    const expiredLoader = await plugin.auth.loader(async () => ({
      type: "oauth",
      access: "",
      refresh: "expired_rt",
      expires: 1,
    }))
    let caught = null
    try {
      await expiredLoader.fetch(`${BASE}/chat/completions`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ model: "gemini-neon", messages: [{ role: "user", content: "hi" }] }),
      })
    } catch (err) {
      caught = err
    }
    expect(caught?.signIn).toBe("expired")

    // 5. Required tool_call automatic recovery retry before response starts
    let attempt = 0
    mockBehavior = {
      onQuery(stream, { textMsg }) {
        attempt++
        stream.respond({ ":status": 200, "content-type": "application/grpc", "grpc-status": "0" })
        if (attempt === 1) {
          stream.end(Buffer.from(makeGenerateFrame({ text: "Oops I forgot the tool call", mode: 3, completed: true })))
          return
        }
        expect(textMsg).toContain("[Format Recovery Notice]")
        stream.end(
          Buffer.from(
            makeGenerateFrame({
              text: '```tool_call\n{"name":"ping","arguments":{"host":"8.8.8.8"}}\n```\n',
              mode: 3,
              completed: true,
            }),
          ),
        )
      },
    }
    const rRecover = await loaded.fetch(`${BASE}/chat/completions`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        model: "gemini-neon",
        tool_choice: "required",
        tools: [{ type: "function", function: { name: "ping", parameters: { type: "object", required: ["host"], properties: { host: { type: "string" } } } } }],
        messages: [{ role: "user", content: "ping 8.8.8.8" }],
      }),
    })
    expect(rRecover.status).toBe(200)
    expect(attempt).toBe(2)
    const jRecover = await rRecover.json()
    expect(jRecover.choices[0].message.tool_calls[0].function.arguments).toContain("8.8.8.8")
  })
})

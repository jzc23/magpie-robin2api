// Robin2API Chat Completions engine: model catalog, thinking level resolution,
// prompt assembly, streaming gRPC ProcessQuery execution, prefix continuation cache,
// tool recovery, empty-reply retry, downgrade backoff, and OpenAI SSE/JSON responses.
// Ported from Robin2API (internal/engine/turn.go & internal/gateway/openai.go).

import { createHash, randomBytes } from "node:crypto"
import { grpcStream } from "./grpc.mjs"
import {
  ROBIN_ORIGIN,
  RPC_PROCESS_QUERY,
  USER_AGENT,
  buildTurnWire,
  decodeContinuationFrame,
  decodeGenerateFrame,
} from "./robin-wire.mjs"
import { decodePassiveQuota, isConfirmedDeepExcluded, isConfirmedFree } from "./rpc.mjs"
import {
  ProtoError,
  Splitter,
  buildStructuredInstruction,
  buildToolInstruction,
  buildToolRecoveryInstruction,
  buildToolTailReminder,
  compilePolicy,
  extractFallbackToolCalls,
  formatCallerToolResult,
  normalizeResponseFormat,
  validateStructuredOutput,
} from "./toolproto.mjs"
import {
  MAX_IMAGES_HARD_LIMIT,
  downloadRemoteImages,
  parseImageReference,
} from "./media.mjs"
import { MAX_PROMPT_BYTES, buildContinuationPlan } from "./prefix-cache.mjs"

export const MODEL_CATALOG = [
  {
    id: "gemini-auto",
    name: "Gemini Auto",
    modeCategory: -1,
    contextWindow: 128_000,
    maxTokens: 8192,
    reasoning: false,
  },
  {
    id: "gemini-neon",
    name: "Gemini Neon",
    modeCategory: 3,
    contextWindow: 512_000,
    maxTokens: 16_384,
    reasoning: true,
  },
  {
    id: "gemini-hydrogen",
    name: "Gemini Hydrogen",
    modeCategory: 1,
    contextWindow: 512_000,
    maxTokens: 16_384,
    reasoning: true,
  },
  {
    id: "gemini-flash-lite",
    name: "Gemini Flash Lite",
    modeCategory: 6,
    contextWindow: 128_000,
    maxTokens: 8192,
    reasoning: true,
  },
  {
    id: "gemini-carbon",
    name: "Gemini Carbon",
    modeCategory: 8,
    contextWindow: 512_000,
    maxTokens: 16_384,
    reasoning: true,
  },
]

const MODEL_MAP = new Map(MODEL_CATALOG.map((m) => [m.id, m]))

export function canonicalModel(raw) {
  let s = String(raw ?? "").trim()
  if (s.startsWith("robin/")) s = s.slice("robin/".length)
  if (s.startsWith("models/")) s = s.slice("models/".length)
  return MODEL_MAP.get(s) ?? null
}

export function modelEntry(spec) {
  const base = {
    name: spec.name,
    limit: { context: spec.contextWindow, output: spec.maxTokens },
    tool_call: true,
    reasoning: spec.reasoning,
    attachment: true,
    modalities: { input: ["text", "image"], output: ["text"] },
  }
  if (spec.reasoning) {
    base.variants = {
      none: { reasoning_effort: "none" },
      low: { reasoning_effort: "low" },
      medium: { reasoning_effort: "medium" },
      high: { reasoning_effort: "high" },
    }
  }
  return base
}

export function modelsForSubscription(sub, { allModels = false } = {}) {
  const out = {}
  for (const spec of MODEL_CATALOG) {
    if (!allModels && sub) {
      if (spec.id === "gemini-neon" && isConfirmedFree(sub)) continue
      if (spec.id === "gemini-carbon" && isConfirmedDeepExcluded(sub)) continue
    }
    out[spec.id] = modelEntry(spec)
  }
  return out
}

export class TurnError extends Error {
  constructor({
    code,
    status = 502,
    message = "",
    retryAfter = 0,
    verifiedEmpty = false,
    emptyReason = "",
    downgradeCode = 0,
    responseStarted = false,
    preconditionFail = false,
  }) {
    super(message ? `${code}: ${message}` : code)
    this.code = code
    this.status = status
    this.detail = message
    this.retryAfter = retryAfter
    this.verifiedEmpty = verifiedEmpty
    this.emptyReason = emptyReason
    this.downgradeCode = downgradeCode
    this.responseStarted = responseStarted
    this.preconditionFail = preconditionFail
  }
}

export function resolveThinkingLevel(explicit, effort) {
  if (explicit !== undefined && explicit !== null) {
    const n = Number(explicit)
    if (!Number.isInteger(n) || n < 0 || n > 4) {
      throw new TurnError({ code: "ROBIN_THINK_LEVEL_INVALID", status: 400, message: "thinking_level must be 0..4" })
    }
    if (n === 3) {
      throw new TurnError({
        code: "ROBIN_DEEP_THINK_UNSUPPORTED",
        status: 422,
        message: "asynchronous deep think (3) is unsupported",
      })
    }
    return n
  }
  const e = String(effort ?? "").trim().toLowerCase()
  if (e) {
    if (["none", "minimal", "off", "0"].includes(e)) return 0
    if (e === "low") return 1
    if (["medium", "high", "xhigh"].includes(e)) return 2
    return 2
  }
  return 2
}

export function quotaDowngradeCode(code) {
  if (code === 2 || code === 3 || code === 6) return "ROBIN_QUOTA_DEPLETED"
  if (code === 8) return "ROBIN_QUOTA_TRANSIENT"
  return ""
}

function computeDowngradeBackoffDelayMs(attempt) {
  const schedule = [4000, 9000]
  const idx = Math.max(0, Math.min(attempt, schedule.length - 1))
  const factor = 1 + (Math.random() * 2 - 1) * 0.15
  return Math.max(1, Math.round(schedule[idx] * factor))
}

function isRecoverableToolError(code) {
  return [
    "ROBIN_TOOL_SYNTAX_BAD",
    "ROBIN_TOOL_CALL_MISSING",
    "ROBIN_TOOL_SCHEMA_INVALID",
    "ROBIN_TOOL_ARGS_INVALID",
    "ROBIN_TOOL_TRUNCATED",
    "ROBIN_TOOL_UNKNOWN",
    "ROBIN_TOOL_CHOICE_MISMATCH",
  ].includes(code)
}

function estimateTokens(s) {
  if (!s) return 0
  return Math.max(1, Math.floor((Buffer.byteLength(s, "utf8") + 3) / 4))
}

export function computeRevisedDelta(prev, next) {
  if (!next) return ""
  if (!prev) return next
  if (next.startsWith(prev)) return next.slice(prev.length)

  const searchStart = Math.max(0, prev.length - 256)
  for (const win of [64, 32, 16]) {
    if (prev.length < win) continue
    const anchor = prev.slice(prev.length - win)
    if (anchor.length < 8) continue
    const rel = next.lastIndexOf(anchor)
    if (rel >= searchStart) {
      const after = rel + anchor.length
      if (after <= next.length) return next.slice(after)
    }
  }
  if (next.length > prev.length) return next.slice(prev.length)
  return ""
}

function normalizeRawToolArguments(raw) {
  if (raw === undefined || raw === null) return "{}"
  if (typeof raw === "string") {
    const t = raw.trim()
    return t || "{}"
  }
  try {
    return JSON.stringify(raw)
  } catch {
    return "{}"
  }
}

function extractContentParts(raw, allowImages, remainingImageQuota) {
  if (raw === null || raw === undefined) return { text: "", images: [] }
  if (typeof raw === "string") return { text: raw, images: [] }
  if (!Array.isArray(raw)) {
    throw new ProtoError("ROBIN_MSG_CONTENT_INVALID", 400, "unsupported content type")
  }
  const texts = []
  const images = []
  for (const item of raw) {
    if (!item || typeof item !== "object") continue
    const pt = String(item.type ?? "")
    if (pt === "text" || pt === "input_text" || pt === "output_text") {
      if (typeof item.text === "string") texts.push(item.text)
    } else if (pt === "image_url" || pt === "input_image") {
      if (!allowImages) {
        throw new ProtoError("ROBIN_MEDIA_ROLE_INVALID", 400, "images are only supported in user messages")
      }
      if (images.length >= remainingImageQuota) {
        throw new ProtoError("ROBIN_MEDIA_COUNT_LIMIT", 413, "image count exceeds context window budget")
      }
      let rawURL = ""
      if (pt === "input_image") {
        rawURL = typeof item.image_url === "string" ? item.image_url : ""
      } else if (typeof item.image_url === "string") {
        rawURL = item.image_url
      } else if (item.image_url && typeof item.image_url === "object") {
        rawURL = typeof item.image_url.url === "string" ? item.image_url.url : ""
      }
      try {
        images.push(parseImageReference(rawURL))
      } catch (err) {
        throw new ProtoError("ROBIN_MEDIA_INVALID", 400, err?.message ?? String(err))
      }
    }
  }
  return { text: texts.join("\n"), images }
}

export function normalizeChatMessages(raw, maxImages = MAX_IMAGES_HARD_LIMIT) {
  if (!Array.isArray(raw) || raw.length === 0) {
    throw new ProtoError("ROBIN_MESSAGES_EMPTY", 400, "messages array cannot be empty")
  }
  const out = []
  const images = []
  for (const rm of raw) {
    const role = String(rm?.role ?? "").trim()
    if (!["system", "developer", "user", "assistant", "tool"].includes(role)) {
      throw new ProtoError("ROBIN_ROLE_UNSUPPORTED", 400, `unsupported role: ${role}`)
    }
    const { text, images: msgImgs } = extractContentParts(rm.content, role === "user", maxImages - images.length)
    images.push(...msgImgs)
    const toolCalls = Array.isArray(rm.tool_calls)
      ? rm.tool_calls.map((tc) => ({
          id: String(tc?.id ?? ""),
          type: tc?.type || "function",
          function: {
            name: String(tc?.function?.name ?? ""),
            arguments: normalizeRawToolArguments(tc?.function?.arguments),
          },
        }))
      : []
    out.push({
      role,
      name: String(rm?.name ?? "").trim(),
      content: text,
      toolCallID: String(rm?.tool_call_id ?? ""),
      toolCalls,
    })
  }
  return { messages: out, images }
}

export function assembleTurnPrompt(history, policy, rf) {
  const directives = []
  const dialogue = []
  for (const item of history) {
    if (item.role === "system" || item.role === "developer") {
      if (item.content) directives.push(item.content)
    } else if (item.role === "user") {
      dialogue.push(`### User\n${item.content}`)
    } else if (item.role === "assistant") {
      let segment = `### Assistant\n${item.content}`
      if (item.toolCalls?.length > 0) {
        segment += `\n[Recorded tool_call requests from earlier assistant turn; awaiting client output]\n${JSON.stringify(item.toolCalls)}`
      }
      dialogue.push(segment)
    } else if (item.role === "tool") {
      dialogue.push(formatCallerToolResult(item.toolCallID, item.content, null, item.name))
    }
  }
  if (dialogue.length === 0) {
    if (directives.length === 0) {
      throw new ProtoError("ROBIN_USER_MSG_REQUIRED", 400, "at least one non-system message is required")
    }
    dialogue.push("### User\nContinue.")
  }

  const fnGuide = buildToolInstruction(policy)
  if (fnGuide) directives.push(fnGuide)
  const jsonGuide = buildStructuredInstruction(rf)
  if (jsonGuide) directives.push(jsonGuide)

  const sysBlock = directives.join("\n\n")
  const bodyBlock = `<dialogue>\n${dialogue.join("\n\n")}\n</dialogue>${buildToolTailReminder(policy)}`
  const fullPrompt = sysBlock ? `[System Instructions]\n${sysBlock}\n\n${bodyBlock}` : bodyBlock

  if (Buffer.byteLength(fullPrompt, "utf8") > MAX_PROMPT_BYTES) {
    throw new ProtoError("ROBIN_PROMPT_OVERFLOW", 413, "prompt exceeds the context window limit")
  }
  // Keep system instructions inline in field 1 to avoid upstream field-29 truncation.
  return { systemPrompt: "", fullPrompt }
}

function applyToolConfigChoice(tools, choice, toolConfig) {
  if (!Array.isArray(tools) || tools.length === 0 || !toolConfig || typeof toolConfig !== "object") return choice
  const fcc = toolConfig.functionCallingConfig
  if (!fcc || typeof fcc !== "object") return choice
  const allowed = fcc.allowedFunctionNames
  if (!Array.isArray(allowed) || allowed.length !== 1 || typeof allowed[0] !== "string" || !allowed[0]) return choice
  const target = allowed[0]
  if (!tools.some((t) => t?.function?.name === target)) return choice
  const modeStr = String(fcc.mode ?? "").toUpperCase()
  if (choice === null || choice === undefined || choice === "required" || (choice === "auto" && modeStr === "ANY")) {
    return { type: "function", function: { name: target } }
  }
  return choice
}

function sleepAbortable(ms, signal) {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(new TurnError({ code: "ROBIN_CLIENT_ABORTED", status: 499 }))
      return
    }
    const onAbort = () => {
      clearTimeout(t)
      reject(new TurnError({ code: "ROBIN_CLIENT_ABORTED", status: 499 }))
    }
    const t = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort)
      resolve()
    }, ms)
    t.unref?.()
    signal?.addEventListener("abort", onAbort, { once: true })
  })
}

async function runSingleAttempt({
  req,
  spec,
  accountID,
  ownerID,
  getAccessToken,
  rpcClient,
  uploader,
  prefixCache,
  prefixEnabled,
  plan,
  lease,
  prefixState,
  seedGuard,
  origin = ROBIN_ORIGIN,
  connect,
  onPassiveQuota,
  postCompleteGraceMs = 2000,
  postToolIdleGraceMs = 6000,
  signal,
}) {
  const token = await getAccessToken(signal)

  let blobRefs = []
  if (req.images.length > 0) {
    const tokHash = createHash("sha256").update(token).digest("hex").slice(0, 16)
    const scope = `${accountID}:${tokHash}`
    try {
      blobRefs = await uploader.uploadBatch({ accountScope: scope, accessToken: token, images: req.images, signal })
    } catch (err) {
      throw new TurnError({ code: "ROBIN_MEDIA_UPLOAD_FAIL", status: 502, message: err?.message ?? String(err) })
    }
  }

  let promptText = req.fullPrompt
  let sysText = req.systemPrompt
  let contBytes = null
  let expectedConvID = ""
  if (lease && plan.deltaPrompt) {
    promptText = plan.deltaPrompt
    sysText = ""
    contBytes = lease.contBytes
    expectedConvID = lease.convID
  }

  let modeCategory = null
  let thinkingLevel = null
  let smartModelSelection = false
  if (spec.modeCategory >= 0) {
    modeCategory = spec.modeCategory
    thinkingLevel = req.thinkingLevel
  } else {
    smartModelSelection = true
  }

  let wireBody
  try {
    wireBody = buildTurnWire({
      userText: promptText,
      systemText: sysText,
      images: blobRefs,
      modeCategory,
      thinkingLevel,
      smartModelSelection,
      temporaryChat: !req.nativeYoutube,
      allowNativeTools: req.nativeSearch || req.nativeYoutube,
      continuation: contBytes,
    })
  } catch (err) {
    throw new TurnError({ code: "ROBIN_PROMPT_OVERFLOW", status: 413, message: err?.message ?? String(err) })
  }

  const splitter = new Splitter(req.policy)
  let rawTextSeen = ""
  let emittedTextLen = 0
  let committedText = ""
  let toolCalls = []
  let responseStarted = false
  let lastConvID = ""
  let lastContHandle = null
  let observedMode = null
  let modelCompleted = false
  let lastShape = {
    shareableTextBytes: 0,
    thoughtsPresent: false,
    thoughtBytes: 0,
    structuredPresent: false,
    refusalPresent: false,
    completenessState: null,
  }
  let lastDowngrade = null
  let lastFallback = null
  let passiveQuota = null
  let idleTimer = null

  const mustEmitToolCall = Boolean(req.policy?.requiresToolCall())
  const emitStreamPreview = () => {
    if (!req.onTextDelta || req.responseFormat || mustEmitToolCall) return
    if (expectedConvID && lastConvID !== expectedConvID) return
    const visibleNow = committedText + splitter.preview()
    if (visibleNow.length > emittedTextLen) {
      const delta = visibleNow.slice(emittedTextLen)
      req.onTextDelta(delta)
      emittedTextLen = visibleNow.length
      responseStarted = true
    }
  }

  const clearIdleTimer = () => {
    if (idleTimer) {
      clearTimeout(idleTimer)
      idleTimer = null
    }
  }

  const resetIdleTimer = (ctrl) => {
    clearIdleTimer()
    let ms = 0
    if (modelCompleted && rawTextSeen.trim() !== "" && !splitter.inToolFence()) {
      ms = postCompleteGraceMs
    } else if (toolCalls.length > 0 && !splitter.inToolFence()) {
      ms = postToolIdleGraceMs
    }
    if (ms > 0) {
      idleTimer = setTimeout(() => ctrl.stopEarly(), ms)
      idleTimer.unref?.()
    }
  }

  let streamResult
  try {
    streamResult = await grpcStream({
      origin,
      path: RPC_PROCESS_QUERY,
      accessToken: token,
      body: wireBody,
      timeoutMs: 10 * 60 * 1000,
      userAgent: USER_AGENT,
      signal,
      ...(connect ? { connect } : {}),
      onHeaders(status, _headers, ctrl) {
        if (status === 429) {
          ctrl.abortWithError(new TurnError({ code: "ROBIN_QUOTA_DEPLETED", status: 429 }))
        } else if (status === 401 || status === 403) {
          ctrl.abortWithError(new TurnError({ code: "ROBIN_UPSTREAM_FORBIDDEN", status }))
        } else if (status === 503) {
          ctrl.abortWithError(new TurnError({ code: "ROBIN_UPSTREAM_DOWN", status: 503 }))
        } else if (status !== 200) {
          ctrl.abortWithError(new TurnError({ code: "ROBIN_UPSTREAM_HTTP_ERR", status: 502, message: `HTTP ${status}` }))
        }
      },
      onFrame(fBytes, ctrl) {
        try {
          const ch = decodeContinuationFrame(fBytes)
          if (ch) {
            lastContHandle = ch
            if (!lastConvID) lastConvID = ch.conversationID
          }
        } catch {}

        let gf
        try {
          gf = decodeGenerateFrame(fBytes)
        } catch (err) {
          throw new TurnError({
            code: "ROBIN_UPSTREAM_FRAME_BAD",
            status: 502,
            message: err?.message ?? String(err),
            responseStarted,
          })
        }
        if (!gf) return

        if (gf.conversationID) {
          if (expectedConvID && gf.conversationID !== expectedConvID && !responseStarted) {
            throw new TurnError({ code: "ROBIN_CACHE_REPLAY_NEEDED", status: 502 })
          }
          lastConvID = gf.conversationID
        }
        if (gf.resolvedModeCategory !== null) observedMode = gf.resolvedModeCategory
        if (gf.downgradeCode !== null && gf.downgradeCode !== 0) lastDowngrade = gf.downgradeCode
        if (gf.fallback !== null) lastFallback = gf.fallback
        if (gf.completed) modelCompleted = true
        lastShape = gf.shape

        const pq = decodePassiveQuota(gf.parsedClientFields)
        if (pq) passiveQuota = pq

        if (lastDowngrade !== null) {
          const qCode = quotaDowngradeCode(lastDowngrade)
          if (qCode && !responseStarted) {
            throw new TurnError({ code: qCode, status: 429, downgradeCode: lastDowngrade })
          }
        }

        if (spec.modeCategory >= 0 && observedMode !== null && observedMode !== spec.modeCategory && !responseStarted) {
          throw new TurnError({
            code: "ROBIN_MODEL_DRIFT_REJECTED",
            status: 502,
            message: `requested mode ${spec.modeCategory} but upstream resolved mode ${observedMode}`,
          })
        }

        if (gf.hasText) {
          const feedDelta = (delta) => {
            if (!delta) return
            let evs
            try {
              evs = splitter.push(delta)
            } catch (err) {
              throw new TurnError({
                code: err?.code || "ROBIN_TOOL_SYNTAX_BAD",
                status: 502,
                message: err?.message ?? String(err),
                responseStarted,
              })
            }
            for (const ev of evs) {
              if (ev.type === "content") committedText += ev.text
              else if (ev.type === "call" && ev.call) toolCalls.push(ev.call)
            }
            emitStreamPreview()
          }

          if (gf.text.startsWith(rawTextSeen)) {
            const delta = gf.text.slice(rawTextSeen.length)
            rawTextSeen = gf.text
            feedDelta(delta)
          } else if (!responseStarted) {
            const freshSplitter = new Splitter(req.policy)
            Object.assign(splitter, freshSplitter)
            committedText = ""
            toolCalls = []
            rawTextSeen = gf.text
            let evs
            try {
              evs = splitter.push(gf.text)
            } catch (err) {
              throw new TurnError({
                code: err?.code || "ROBIN_TOOL_SYNTAX_BAD",
                status: 502,
                message: err?.message ?? String(err),
              })
            }
            for (const ev of evs) {
              if (ev.type === "content") committedText += ev.text
              else if (ev.type === "call" && ev.call) toolCalls.push(ev.call)
            }
          } else {
            const delta = computeRevisedDelta(rawTextSeen, gf.text)
            if (delta) {
              rawTextSeen = gf.text
              feedDelta(delta)
            } else if (gf.text.length > rawTextSeen.length) {
              rawTextSeen = gf.text
            }
          }

          if (splitter.suppressed() && (toolCalls.length > 0 || committedText.trim() !== "")) {
            modelCompleted = true
            ctrl.stopEarly()
            return
          }
        }
        resetIdleTimer(ctrl)
      },
    })
  } catch (err) {
    clearIdleTimer()
    if (err instanceof TurnError) throw err
    if (err?.name === "AbortError" || err?.code === "ROBIN_CLIENT_ABORTED") {
      throw new TurnError({ code: "ROBIN_CLIENT_ABORTED", status: 499, responseStarted })
    }
    throw new TurnError({
      code: err?.code || "ROBIN_STREAM_BROKEN",
      status: err?.status || 502,
      message: err?.message ?? String(err),
      responseStarted,
    })
  } finally {
    clearIdleTimer()
  }

  if (!streamResult.earlyStopped) {
    const gs = streamResult.grpcStatus
    if (gs === 8) throw new TurnError({ code: "ROBIN_QUOTA_DEPLETED", status: 429, responseStarted })
    if (gs === 7 || gs === 16) throw new TurnError({ code: "ROBIN_UPSTREAM_FORBIDDEN", status: 403, responseStarted })
    if (gs === 9) {
      throw new TurnError({ code: "ROBIN_UPSTREAM_PRECONDITION", status: 412, preconditionFail: true, responseStarted })
    }
    if (gs !== 0) {
      if (lease && !responseStarted) throw new TurnError({ code: "ROBIN_CACHE_REPLAY_NEEDED", status: 502 })
      throw new TurnError({ code: "ROBIN_TURN_ABORTED", status: 502, message: `grpc-status=${gs}`, responseStarted })
    }
  }

  let finEvs
  try {
    finEvs = splitter.flush(false)
  } catch (err) {
    throw new TurnError({
      code: err?.code || "ROBIN_TOOL_SYNTAX_BAD",
      status: 502,
      message: err?.message ?? String(err),
      responseStarted,
    })
  }
  for (const ev of finEvs) {
    if (ev.type === "content") committedText += ev.text
    else if (ev.type === "call" && ev.call) toolCalls.push(ev.call)
  }

  let finalText = committedText

  if (toolCalls.length === 0 && req.policy?.enabled) {
    const fb = extractFallbackToolCalls(finalText, req.policy)
    if (fb.calls.length > 0) {
      toolCalls = fb.calls
      finalText = fb.cleaned
    }
  }

  if (req.responseFormat && toolCalls.length === 0) {
    try {
      finalText = validateStructuredOutput(finalText, req.responseFormat)
    } catch (err) {
      throw new TurnError({
        code: "ROBIN_STRUCTURED_SCHEMA_BAD",
        status: 502,
        message: err?.message ?? String(err),
        responseStarted,
      })
    }
  }

  try {
    req.policy?.validateCompletion(toolCalls.length)
  } catch (err) {
    throw new TurnError({
      code: "ROBIN_TOOL_CALL_MISSING",
      status: 502,
      message: err?.message ?? String(err),
      responseStarted,
    })
  }

  if (toolCalls.length === 0 && finalText.trim() === "") {
    const reason = rawTextSeen.length > 0 ? "whitespace_only" : lastShape.thoughtsPresent ? "thoughts_only" : "no_text"
    const canRetryEmpty =
      modelCompleted &&
      lastShape.shareableTextBytes === 0 &&
      !lastShape.structuredPresent &&
      !lastShape.refusalPresent &&
      (lastFallback === null || lastFallback === 0) &&
      lastDowngrade === null
    throw new TurnError({
      code: "ROBIN_EMPTY_REPLY",
      status: 502,
      verifiedEmpty: canRetryEmpty,
      emptyReason: reason,
      responseStarted,
    })
  }

  if (req.onTextDelta && finalText.length > emittedTextLen) {
    req.onTextDelta(finalText.slice(emittedTextLen))
  }

  if (passiveQuota) {
    onPassiveQuota?.(passiveQuota)
  }

  if (req.nativeYoutube && lastConvID && rpcClient) {
    void rpcClient.deleteConversation(token, lastConvID).catch(() => {})
  }

  let savedBytes = 0
  if (plan.eligible && lastContHandle && !splitter.suppressed()) {
    const nextHash = plan.computeNextPrefixHash({ role: "assistant", content: finalText, toolCalls })
    if (lease) {
      savedBytes = Math.max(0, plan.fullPromptChars - plan.deltaPromptChars)
      lease.commit(nextHash, lastContHandle.conversationID, lastContHandle.rawBytes, savedBytes)
    } else if (plan.canSeed && prefixEnabled && prefixCache) {
      if (prefixCache.saveTurnCursor(ownerID, "chat", accountID, nextHash, lastContHandle.conversationID, lastContHandle.rawBytes, seedGuard)) {
        if (prefixState === "miss") prefixState = "seed"
      }
    }
  }

  const promptTokens = estimateTokens(req.fullPrompt)
  const cachedTokens = lease && savedBytes > 0 ? Math.min(promptTokens, Math.floor(savedBytes / 4)) : 0
  let completionTokens = estimateTokens(finalText)
  for (const tc of toolCalls) {
    completionTokens += estimateTokens((tc.function?.name ?? "") + (tc.function?.arguments ?? ""))
  }

  return {
    model: spec.id,
    text: finalText,
    toolCalls,
    finishReason: toolCalls.length > 0 ? "tool_calls" : "stop",
    promptTokens,
    cachedTokens,
    completionTokens,
    prefixCacheState: prefixState,
    conversationID: lastConvID,
  }
}

export async function executeTurn({
  req,
  accountID,
  ownerID = "magpie",
  getAccessToken,
  rpcClient,
  uploader,
  prefixCache,
  prefixEnabled = true,
  downgradeBackoffRetries = 2,
  origin = ROBIN_ORIGIN,
  connect,
  onPassiveQuota,
  fetchImpl = globalThis.fetch,
  lookupImpl,
  postCompleteGraceMs,
  postToolIdleGraceMs,
  signal,
}) {
  const spec = canonicalModel(req.model)
  if (!spec) {
    throw new TurnError({ code: "ROBIN_MODEL_UNSUPPORTED", status: 400, message: `unsupported model: ${req.model}` })
  }

  if (req.images.length > 0) {
    try {
      await downloadRemoteImages(req.images, { timeoutMs: 30_000, fetchImpl, ...(lookupImpl ? { lookupImpl } : {}), signal })
    } catch (err) {
      throw new TurnError({ code: "ROBIN_MEDIA_FETCH_FAIL", status: 400, message: err?.message ?? String(err) })
    }
  }

  let plan = { eligible: false, canHit: false, canSeed: false, computeNextPrefixHash: () => "" }
  if (prefixEnabled && prefixCache) {
    plan = buildContinuationPlan({
      model: spec.id,
      thinkingLevel: req.thinkingLevel,
      messages: req.messages,
      policy: req.policy,
      storeDisabled: req.storeDisabled,
      hasImages: req.images.length > 0,
      hasStructured: Boolean(req.responseFormat),
      nativeSearch: req.nativeSearch,
      nativeYoutube: req.nativeYoutube,
      fullPromptLen: req.fullPrompt.length,
    })
    if (!plan.eligible) prefixCache.recordBypass()
  }

  const baseFullPrompt = req.fullPrompt
  let emptyRetries = 0
  let toolRecoveryRetries = 0
  let forceFullReplay = false
  let downgradeBackoffs = 0

  while (true) {
    let lease = null
    let prefixState = "bypass"
    if (prefixEnabled && prefixCache && plan.eligible && !forceFullReplay) {
      prefixState = "miss"
      if (plan.canHit) {
        lease = prefixCache.acquireLease(ownerID, "chat", plan.prefixHash, accountID)
        if (lease) prefixState = "hit"
      }
    }
    const seedGuard = prefixCache ? prefixCache.captureGuard(ownerID, accountID) : null

    try {
      return await runSingleAttempt({
        req,
        spec,
        accountID,
        ownerID,
        getAccessToken,
        rpcClient,
        uploader,
        prefixCache,
        prefixEnabled,
        plan,
        lease,
        prefixState,
        seedGuard,
        origin,
        connect,
        onPassiveQuota,
        ...(postCompleteGraceMs !== undefined ? { postCompleteGraceMs } : {}),
        ...(postToolIdleGraceMs !== undefined ? { postToolIdleGraceMs } : {}),
        signal,
      })
    } catch (turnErr) {
      let activeErr = turnErr
      const canPrefixFallback =
        activeErr instanceof TurnError &&
        (["ROBIN_CACHE_REPLAY_NEEDED", "ROBIN_EMPTY_REPLY", "ROBIN_UPSTREAM_FRAME_BAD"].includes(activeErr.code) ||
          isRecoverableToolError(activeErr.code))

      if (lease && activeErr instanceof TurnError && !activeErr.responseStarted && canPrefixFallback) {
        lease.invalidate()
        prefixCache?.recordFallback()
        try {
          return await runSingleAttempt({
            req,
            spec,
            accountID,
            ownerID,
            getAccessToken,
            rpcClient,
            uploader,
            prefixCache,
            prefixEnabled,
            plan,
            lease: null,
            prefixState: "fallback",
            seedGuard,
            origin,
            connect,
            onPassiveQuota,
            ...(postCompleteGraceMs !== undefined ? { postCompleteGraceMs } : {}),
            ...(postToolIdleGraceMs !== undefined ? { postToolIdleGraceMs } : {}),
            signal,
          })
        } catch (err2) {
          activeErr = err2
        }
      } else if (lease) {
        lease.invalidate()
      }

      if (!(activeErr instanceof TurnError) || activeErr.responseStarted || signal?.aborted) {
        throw activeErr
      }

      if (isRecoverableToolError(activeErr.code) && req.policy?.enabled && toolRecoveryRetries < 1) {
        toolRecoveryRetries++
        forceFullReplay = true
        req.fullPrompt = baseFullPrompt + buildToolRecoveryInstruction(req.policy, activeErr.code, activeErr.detail)
        continue
      }
      if (activeErr.verifiedEmpty && emptyRetries < 1) {
        emptyRetries++
        continue
      }
      if (activeErr.code === "ROBIN_QUOTA_TRANSIENT" && downgradeBackoffs < downgradeBackoffRetries) {
        const delay = computeDowngradeBackoffDelayMs(downgradeBackoffs)
        downgradeBackoffs++
        await sleepAbortable(delay, signal)
        continue
      }
      throw activeErr
    }
  }
}

function errorJSON(status, type, code, message) {
  return new Response(JSON.stringify({ error: { message, type, code } }), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8" },
  })
}

function mapErrorResponse(err) {
  if (err?.signIn === "expired") {
    throw Object.assign(new Error(err.message), { signIn: "expired" })
  }
  if (err?.name === "AbortError") throw err
  if (err instanceof ProtoError) {
    return errorJSON(err.status, err.status >= 500 ? "api_error" : "invalid_request_error", err.code, err.message)
  }
  if (err instanceof TurnError) {
    const type = err.status === 429 ? "rate_limit_error" : err.status >= 400 && err.status < 500 ? "invalid_request_error" : "api_error"
    const headers = { "Content-Type": "application/json; charset=utf-8" }
    if (err.retryAfter > 0) headers["Retry-After"] = String(err.retryAfter)
    return new Response(JSON.stringify({ error: { message: err.message, type, code: err.code } }), {
      status: err.status,
      headers,
    })
  }
  return errorJSON(err?.status || 502, "api_error", err?.code || "ROBIN_RPC_ERROR", err?.message ?? String(err))
}

export async function handleChatRequest({
  url,
  method,
  headers,
  bodyText,
  signal,
  accountID,
  getAccessToken,
  rpcClient,
  uploader,
  prefixCache,
  prefixEnabled = true,
  nativeSearchDefault = false,
  origin = ROBIN_ORIGIN,
  connect,
  onPassiveQuota,
  fetchImpl = globalThis.fetch,
  lookupImpl,
  keepaliveMs = 15_000,
}) {
  if (method !== "POST" || !url.pathname.endsWith("/chat/completions")) {
    return errorJSON(404, "invalid_request_error", "ROBIN_ENDPOINT_UNSUPPORTED", "Robin provider supports POST /v1/chat/completions")
  }

  let body
  try {
    body = JSON.parse(bodyText)
  } catch {
    return errorJSON(400, "invalid_request_error", "ROBIN_PAYLOAD_NOT_JSON", "malformed JSON request")
  }

  const reqModel = String(body?.model ?? "").trim() || "gemini-neon"
  const spec = canonicalModel(reqModel)
  if (!spec) {
    return errorJSON(400, "invalid_request_error", "ROBIN_MODEL_UNSUPPORTED", `unsupported model: ${reqModel}`)
  }

  const effortHeader = headers.get("x-magpie-effort") ?? ""
  const effort =
    (typeof body.reasoning_effort === "string" && body.reasoning_effort.trim()) ||
    (typeof body.reasoning?.effort === "string" && body.reasoning.effort.trim()) ||
    effortHeader

  let thinkingLevel, policy, rf, messages, images, systemPrompt, fullPrompt
  try {
    thinkingLevel = resolveThinkingLevel(body.thinking_level, effort)
    const effectiveChoice = applyToolConfigChoice(body.tools, body.tool_choice, body.toolConfig)
    policy = compilePolicy(body.tools, effectiveChoice)
    rf = normalizeResponseFormat(body.response_format)
    const norm = normalizeChatMessages(body.messages, MAX_IMAGES_HARD_LIMIT)
    messages = norm.messages
    images = norm.images
    const assembled = assembleTurnPrompt(messages, policy, rf)
    systemPrompt = assembled.systemPrompt
    fullPrompt = assembled.fullPrompt
  } catch (err) {
    return mapErrorResponse(err)
  }

  const sessionHint =
    headers.get("x-magpie-session") ||
    headers.get("x-session-id") ||
    headers.get("x-conversation-id") ||
    String(body.user ?? "").trim()
  const ownerID = sessionHint ? `${accountID}:${sessionHint}` : accountID

  const turnReq = {
    model: spec.id,
    thinkingLevel,
    messages,
    systemPrompt,
    fullPrompt,
    images,
    policy,
    responseFormat: rf,
    storeDisabled: body.store === false,
    nativeSearch: body.native_search === true || (nativeSearchDefault && images.length === 0),
    nativeYoutube: body.native_youtube === true,
    onTextDelta: null,
  }

  const chatID = "chatcmpl-" + randomBytes(12).toString("hex")
  const created = Math.floor(Date.now() / 1000)

  if (!body.stream) {
    try {
      const res = await executeTurn({
        req: turnReq,
        accountID,
        ownerID,
        getAccessToken,
        rpcClient,
        uploader,
        prefixCache,
        prefixEnabled,
        origin,
        connect,
        onPassiveQuota,
        fetchImpl,
        lookupImpl,
        signal,
      })
      const message = {
        role: "assistant",
        content: res.toolCalls.length > 0 && res.text === "" ? null : res.text,
        ...(res.toolCalls.length > 0 ? { tool_calls: res.toolCalls } : {}),
      }
      return new Response(
        JSON.stringify({
          id: chatID,
          object: "chat.completion",
          created,
          model: res.model,
          choices: [{ index: 0, message, finish_reason: res.finishReason }],
          usage: {
            prompt_tokens: res.promptTokens,
            completion_tokens: res.completionTokens,
            total_tokens: res.promptTokens + res.completionTokens,
            prompt_tokens_details: { cached_tokens: res.cachedTokens },
          },
        }),
        {
          status: 200,
          headers: {
            "Content-Type": "application/json; charset=utf-8",
            "X-Robin-Prefix-Cache": res.prefixCacheState,
          },
        },
      )
    } catch (err) {
      return mapErrorResponse(err)
    }
  }

  // Streaming SSE path: wait for first delta OR full completion before opening SSE stream
  // so pre-output errors (429/401/403/412) return real HTTP error status to Magpie for failover!
  const encoder = new TextEncoder()
  const ac = new AbortController()
  const mergedSignal = signal ? AbortSignal.any([signal, ac.signal]) : ac.signal

  let streamController = null
  let streamOpened = false
  let roleEmitted = false
  let kaTimer = null
  const pendingChunks = []

  const enqueueRaw = (str) => {
    const bytes = encoder.encode(str)
    if (streamController) {
      try {
        streamController.enqueue(bytes)
      } catch {}
    } else {
      pendingChunks.push(bytes)
    }
  }

  const emitSSE = (obj) => enqueueRaw(`data: ${JSON.stringify(obj)}\n\n`)

  const ensureRoleChunk = () => {
    if (roleEmitted) return
    roleEmitted = true
    emitSSE({
      id: chatID,
      object: "chat.completion.chunk",
      created,
      model: spec.id,
      choices: [{ index: 0, delta: { role: "assistant" } }],
    })
  }

  let resolveFirstEvent
  let rejectFirstEvent
  const firstEventPromise = new Promise((resolve, reject) => {
    resolveFirstEvent = resolve
    rejectFirstEvent = reject
  })

  const openStream = () => {
    if (streamOpened) return
    streamOpened = true
    resolveFirstEvent()
  }

  const startKeepalive = () => {
    if (!keepaliveMs || keepaliveMs <= 0) return
    kaTimer = setInterval(() => {
      if (streamOpened) enqueueRaw(": keepalive\n\n")
    }, keepaliveMs)
    kaTimer.unref?.()
  }

  const stopKeepalive = () => {
    if (kaTimer) {
      clearInterval(kaTimer)
      kaTimer = null
    }
  }

  turnReq.onTextDelta = (delta) => {
    if (!delta) return
    openStream()
    ensureRoleChunk()
    emitSSE({
      id: chatID,
      object: "chat.completion.chunk",
      created,
      model: spec.id,
      choices: [{ index: 0, delta: { content: delta } }],
    })
  }

  const runPromise = executeTurn({
    req: turnReq,
    accountID,
    ownerID,
    getAccessToken,
    rpcClient,
    uploader,
    prefixCache,
    prefixEnabled,
    origin,
    connect,
    onPassiveQuota,
    fetchImpl,
    lookupImpl,
    signal: mergedSignal,
  })

  runPromise.then(
    (res) => {
      stopKeepalive()
      openStream()
      ensureRoleChunk()
      if (res.toolCalls.length > 0) {
        for (let idx = 0; idx < res.toolCalls.length; idx++) {
          const tc = res.toolCalls[idx]
          emitSSE({
            id: chatID,
            object: "chat.completion.chunk",
            created,
            model: res.model,
            choices: [
              {
                index: 0,
                delta: {
                  tool_calls: [
                    {
                      index: idx,
                      id: tc.id,
                      type: "function",
                      function: { name: tc.function.name, arguments: tc.function.arguments },
                    },
                  ],
                },
              },
            ],
          })
        }
      }
      emitSSE({
        id: chatID,
        object: "chat.completion.chunk",
        created,
        model: res.model,
        choices: [{ index: 0, delta: {}, finish_reason: res.finishReason }],
      })
      if (body.stream_options?.include_usage) {
        emitSSE({
          id: chatID,
          object: "chat.completion.chunk",
          created,
          model: res.model,
          choices: [],
          usage: {
            prompt_tokens: res.promptTokens,
            completion_tokens: res.completionTokens,
            total_tokens: res.promptTokens + res.completionTokens,
            prompt_tokens_details: { cached_tokens: res.cachedTokens },
          },
        })
      }
      enqueueRaw("data: [DONE]\n\n")
      try {
        streamController?.close()
      } catch {}
    },
    (err) => {
      stopKeepalive()
      if (!streamOpened) {
        rejectFirstEvent(err)
        return
      }
      emitSSE({ error: { message: err?.message ?? String(err), type: "api_error" } })
      enqueueRaw("data: [DONE]\n\n")
      try {
        streamController?.close()
      } catch {}
    },
  )

  try {
    await firstEventPromise
  } catch (err) {
    return mapErrorResponse(err)
  }

  startKeepalive()
  const stream = new ReadableStream({
    start(controller) {
      streamController = controller
      for (const chunk of pendingChunks) controller.enqueue(chunk)
      pendingChunks.length = 0
    },
    cancel() {
      stopKeepalive()
      ac.abort(new DOMException("Client cancelled stream", "AbortError"))
    },
  })

  return new Response(stream, {
    status: 200,
    headers: {
      "Content-Type": "text/event-stream; charset=utf-8",
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
    },
  })
}

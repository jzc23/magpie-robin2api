// In-memory HMAC-isolated single-writer-lease Prefix Continuation Cache.
// Ported from Robin2API (internal/cache/prefix.go).

import { createHash, createHmac, randomBytes } from "node:crypto"
import {
  buildToolInstruction,
  buildToolTailReminder,
  canonicalJSON,
  formatCallerToolResult,
  parseBoundedJSON,
} from "./toolproto.mjs"
import { MAX_CONTINUATION_BYTES, MAX_CONVERSATION_ID_LEN } from "./robin-wire.mjs"

export const DEFAULT_MAX_ENTRIES = 160
export const DEFAULT_MAX_ENTRIES_PER_OWNER = 12
export const DEFAULT_IDLE_TTL_MS = 20 * 60 * 1000
export const DEFAULT_MAX_AGE_MS = 50 * 60 * 1000
export const DEFAULT_MAX_TURNS_PER_CONV = 48
export const MAX_PROMPT_BYTES = 4 * 1024 * 1024

const STRICT_TOOL_CALL_ID_RE = /^call([0-9a-f]{24})$/

export function normalizeToolCallID(id) {
  const m = STRICT_TOOL_CALL_ID_RE.exec(String(id ?? ""))
  return m ? `call_${m[1]}` : String(id ?? "")
}

function normalizeMessage(m) {
  if (m.role === "tool") {
    return {
      role: "tool",
      tool_call_id: normalizeToolCallID(m.toolCallID),
      content: m.content ?? "",
    }
  }
  if (m.role === "assistant") {
    const tcs = Array.isArray(m.toolCalls) ? m.toolCalls : []
    if (tcs.length === 0) {
      return { role: "assistant", content: m.content ?? "" }
    }
    const calls = tcs.map((c) => {
      let canonArgs = c.function?.arguments ?? "{}"
      try {
        canonArgs = canonicalJSON(parseBoundedJSON(canonArgs, 400))
      } catch {}
      return {
        id: normalizeToolCallID(c.id),
        name: c.function?.name ?? "",
        arguments: canonArgs,
      }
    })
    const content = String(m.content ?? "").trim() === "" ? "" : String(m.content)
    return { role: "assistant", content, tool_calls: calls }
  }
  return { role: m.role, content: m.content ?? "" }
}

function hashPrefix(policyHash, msgs) {
  const h = createHash("sha256")
  h.update("robin2api-prefix-v1:")
  h.update(policyHash)
  for (const m of msgs) {
    h.update("\0")
    h.update(JSON.stringify(m))
  }
  return h.digest("hex")
}

export function buildContinuationPlan({
  model,
  thinkingLevel,
  messages = [],
  policy = null,
  storeDisabled = false,
  hasImages = false,
  hasStructured = false,
  nativeSearch = false,
  nativeYoutube = false,
  fullPromptLen = 0,
}) {
  const empty = {
    eligible: false,
    canHit: false,
    canSeed: false,
    prefixHash: "",
    deltaPrompt: "",
    fullPromptChars: fullPromptLen,
    deltaPromptChars: 0,
    computeNextPrefixHash: () => "",
  }
  if (storeDisabled || hasImages || hasStructured || nativeSearch || nativeYoutube) return empty
  if (!model || model === "gemini-auto" || messages.length === 0) return empty

  // Guard against normalized tool_call ID collision within the same history.
  const seenNormIDs = new Map()
  for (const m of messages) {
    if (m.role === "assistant" && Array.isArray(m.toolCalls)) {
      for (const tc of m.toolCalls) {
        const norm = normalizeToolCallID(tc.id)
        const prev = seenNormIDs.get(norm)
        if (prev !== undefined && prev !== tc.id) return empty
        seenNormIDs.set(norm, tc.id)
      }
    }
  }

  let lastAsst = -1
  for (let i = messages.length - 1; i >= 0; i--) {
    if (messages[i].role === "assistant") {
      lastAsst = i
      break
    }
  }
  if (lastAsst === messages.length - 1) return empty

  const policyHash = createHash("sha256")
    .update(
      JSON.stringify({
        model,
        thinking: thinkingLevel,
        tools: policy?.serializedTools ?? "[]",
        choice: policy?.choiceMode ?? "auto",
        forced: policy?.forcedName ?? "",
      }),
    )
    .digest("hex")

  const normAll = messages.map(normalizeMessage)
  const plan = {
    eligible: true,
    canHit: false,
    canSeed: true,
    prefixHash: "",
    deltaPrompt: "",
    fullPromptChars: fullPromptLen,
    deltaPromptChars: 0,
    computeNextPrefixHash(assistantMsg) {
      if (!assistantMsg || assistantMsg.role !== "assistant") return ""
      return hashPrefix(policyHash, [...normAll, normalizeMessage(assistantMsg)])
    },
  }

  if (lastAsst >= 0) {
    const rawDelta = messages.slice(lastAsst + 1)
    const allSafe = rawDelta.length > 0 && rawDelta.every((m) => m.role === "user" || m.role === "tool")
    if (allSafe) {
      const prevAsst = messages[lastAsst]
      const callByID = new Map()
      const prevCalls = Array.isArray(prevAsst.toolCalls) ? prevAsst.toolCalls : []
      for (let idx = 0; idx < prevCalls.length; idx++) {
        const c = prevCalls[idx]
        const meta = { idx, name: c.function?.name ?? "" }
        callByID.set(c.id, meta)
        callByID.set(normalizeToolCallID(c.id), meta)
      }
      const parts = []
      let hasToolRes = false
      for (const m of rawDelta) {
        if (m.role === "user") {
          parts.push(`### User\n${m.content ?? ""}`)
        } else {
          hasToolRes = true
          const meta = callByID.get(m.toolCallID) ?? callByID.get(normalizeToolCallID(m.toolCallID))
          parts.push(formatCallerToolResult(m.toolCallID, m.content ?? "", meta ? meta.idx : null, meta ? meta.name : ""))
        }
      }
      let tail = ""
      if (policy?.enabled) {
        tail = buildToolTailReminder(policy)
      } else if (hasToolRes) {
        tail = `\n\n${buildToolInstruction(null)}`
      }
      const delta = parts.join("\n\n") + tail
      if (Buffer.byteLength(delta, "utf8") <= MAX_PROMPT_BYTES) {
        plan.canHit = true
        plan.prefixHash = hashPrefix(policyHash, normAll.slice(0, lastAsst + 1))
        plan.deltaPrompt = delta
        plan.deltaPromptChars = delta.length
      }
    }
  }
  return plan
}

function validHandle(convID, contBytes) {
  return (
    typeof convID === "string" &&
    convID.length > 0 &&
    convID.length <= MAX_CONVERSATION_ID_LEN &&
    contBytes instanceof Uint8Array &&
    contBytes.length > 0 &&
    contBytes.length <= MAX_CONTINUATION_BYTES
  )
}

export class PrefixCache {
  constructor({
    maxEntries = DEFAULT_MAX_ENTRIES,
    maxPerOwner = DEFAULT_MAX_ENTRIES_PER_OWNER,
    idleTTLMs = DEFAULT_IDLE_TTL_MS,
    maxAgeMs = DEFAULT_MAX_AGE_MS,
    maxTurns = DEFAULT_MAX_TURNS_PER_CONV,
    now = () => Date.now(),
  } = {}) {
    this.secret = randomBytes(32)
    this.maxEntries = maxEntries
    this.maxPerOwner = maxPerOwner
    this.idleTTLMs = idleTTLMs
    this.maxAgeMs = maxAgeMs
    this.maxTurns = maxTurns
    this.now = now

    this.byKey = new Map() // insertion-ordered LRU (most recent at end)
    this.byConvID = new Map()
    this.ownerCounts = new Map()
    this.epoch = 0
    this.ownerEpochs = new Map()
    this.accountEpochs = new Map()

    this.stats = { hits: 0, misses: 0, seeds: 0, fallbacks: 0, bypasses: 0, evictions: 0, savedWireBytes: 0 }
  }

  _hmacKey(owner, partition, prefixHash) {
    return createHmac("sha256", this.secret)
      .update(`robin2api-cache:${owner}:${partition}:${prefixHash}`)
      .digest("hex")
  }

  _isExpired(e, nowMs) {
    return nowMs - e.lastUsedAt > this.idleTTLMs || nowMs - e.createdAt > this.maxAgeMs || e.turns >= this.maxTurns
  }

  _deleteEntry(e, countEviction = false) {
    if (this.byKey.get(e.key) === e) {
      this.byKey.delete(e.key)
      const nextCount = (this.ownerCounts.get(e.owner) ?? 1) - 1
      if (nextCount <= 0) this.ownerCounts.delete(e.owner)
      else this.ownerCounts.set(e.owner, nextCount)
      if (countEviction) this.stats.evictions++
    }
    if (this.byConvID.get(e.convID) === e) {
      this.byConvID.delete(e.convID)
    }
    e.alive = false
  }

  _purgeExpired(nowMs) {
    for (const e of [...this.byKey.values()]) {
      if (!e.leased && this._isExpired(e, nowMs)) {
        this._deleteEntry(e, true)
      }
    }
  }

  _evictOldest(owner = "") {
    for (const e of this.byKey.values()) {
      if (e.leased) continue
      if (owner && e.owner !== owner) continue
      this._deleteEntry(e, true)
      return true
    }
    return false
  }

  captureGuard(owner, accountID) {
    return {
      epoch: this.epoch,
      ownerEpoch: this.ownerEpochs.get(owner) ?? 0,
      accountEpoch: this.accountEpochs.get(accountID) ?? 0,
    }
  }

  _guardValid(g, owner, accountID) {
    if (g.epoch !== this.epoch) return false
    if (owner && g.ownerEpoch !== (this.ownerEpochs.get(owner) ?? 0)) return false
    if (accountID && g.accountEpoch !== (this.accountEpochs.get(accountID) ?? 0)) return false
    return true
  }

  acquireLease(owner, partition, prefixHash, accountID) {
    if (!owner || !prefixHash) {
      this.stats.misses++
      return null
    }
    const nowMs = this.now()
    this._purgeExpired(nowMs)
    const key = this._hmacKey(owner, partition, prefixHash)
    const e = this.byKey.get(key)
    if (!e || e.leased) {
      this.stats.misses++
      return null
    }
    if (this._isExpired(e, nowMs)) {
      this._deleteEntry(e, true)
      this.stats.misses++
      return null
    }
    if (accountID && e.accountID !== accountID) {
      this.stats.misses++
      return null
    }
    e.leased = true
    e.generation++
    this.stats.hits++
    const generation = e.generation
    const guard = this.captureGuard(owner, e.accountID)
    let finished = false
    const self = this

    return {
      accountID: e.accountID,
      convID: e.convID,
      contBytes: new Uint8Array(e.contBytes),
      turns: e.turns,
      commit(nextPrefixHash, nextConvID, nextContBytes, savedWireBytes = 0) {
        if (finished) return false
        finished = true
        if (
          !e.alive ||
          e.generation !== generation ||
          !self._guardValid(guard, owner, e.accountID) ||
          !nextPrefixHash ||
          !validHandle(nextConvID, nextContBytes) ||
          nextConvID !== e.convID
        ) {
          if (e.alive && e.generation === generation) self._deleteEntry(e, false)
          return false
        }
        const t = self.now()
        const nextTurns = e.turns + 1
        if (t - e.createdAt > self.maxAgeMs || nextTurns >= self.maxTurns) {
          self._deleteEntry(e, true)
          if (savedWireBytes > 0) self.stats.savedWireBytes += savedWireBytes
          return false
        }
        const nextKey = self._hmacKey(owner, partition, nextPrefixHash)
        const col = self.byKey.get(nextKey)
        if (col && col !== e) self._deleteEntry(col, true)
        self.byKey.delete(e.key)
        e.key = nextKey
        e.contBytes = new Uint8Array(nextContBytes)
        e.turns = nextTurns
        e.lastUsedAt = t
        e.leased = false
        self.byKey.set(nextKey, e)
        if (savedWireBytes > 0) self.stats.savedWireBytes += savedWireBytes
        return true
      },
      invalidate() {
        if (finished) return
        finished = true
        if (e.alive && e.generation === generation) self._deleteEntry(e, false)
      },
    }
  }

  saveTurnCursor(owner, partition, accountID, nextPrefixHash, convID, contBytes, guard) {
    if (!this._guardValid(guard, owner, accountID)) return false
    if (!owner || !accountID || !nextPrefixHash || !validHandle(convID, contBytes)) return false
    const nowMs = this.now()
    this._purgeExpired(nowMs)

    const prevConv = this.byConvID.get(convID)
    if (prevConv) {
      if (prevConv.leased) return false
      this._deleteEntry(prevConv, false)
    }
    const key = this._hmacKey(owner, partition, nextPrefixHash)
    const prevKey = this.byKey.get(key)
    if (prevKey) {
      if (prevKey.leased) return false
      this._deleteEntry(prevKey, false)
    }

    while ((this.ownerCounts.get(owner) ?? 0) >= this.maxPerOwner) {
      if (!this._evictOldest(owner)) return false
    }
    while (this.byKey.size >= this.maxEntries) {
      if (!this._evictOldest("")) return false
    }

    const e = {
      key,
      owner,
      partition,
      accountID,
      convID,
      contBytes: new Uint8Array(contBytes),
      createdAt: nowMs,
      lastUsedAt: nowMs,
      turns: 1,
      leased: false,
      generation: 0,
      alive: true,
    }
    this.byKey.set(key, e)
    this.byConvID.set(convID, e)
    this.ownerCounts.set(owner, (this.ownerCounts.get(owner) ?? 0) + 1)
    this.stats.seeds++
    return true
  }

  recordFallback() {
    this.stats.fallbacks++
  }

  recordBypass() {
    this.stats.bypasses++
  }

  evictByAccount(accountID) {
    this.accountEpochs.set(accountID, (this.accountEpochs.get(accountID) ?? 0) + 1)
    let removed = 0
    for (const e of [...this.byKey.values()]) {
      if (e.accountID === accountID) {
        this._deleteEntry(e, true)
        removed++
      }
    }
    return removed
  }

  clear() {
    this.epoch++
    for (const e of this.byKey.values()) e.alive = false
    this.byKey.clear()
    this.byConvID.clear()
    this.ownerCounts.clear()
  }

  snapshot(enabled = true) {
    let leased = 0
    for (const e of this.byKey.values()) {
      if (e.leased) leased++
    }
    return {
      enabled,
      entries: this.byKey.size,
      maxEntries: this.maxEntries,
      leased,
      ...this.stats,
    }
  }
}

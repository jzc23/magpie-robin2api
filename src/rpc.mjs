// RobinService unary HTTP/2 gRPC calls: GetUserStatus, GetUsageInfo, Terms acceptance, DeleteConversation,
// plus passive quota extraction and Magpie usage window formatting.
// Ported from Robin2API (internal/oauth/robin_rpc.go).

import {
  WIRE_BYTES,
  WIRE_FIXED32,
  WIRE_VARINT,
  concatBytes,
  decodeUtf8Strict,
  fieldBytes,
  fieldString,
  fieldVarint,
  findAll,
  findOne,
  float32Value,
  isValidUtf8,
  parseProto,
  scalarUint64,
} from "./proto.mjs"
import { StreamFrameDecoder, grpcUnary } from "./grpc.mjs"
import {
  ROBIN_ORIGIN,
  RPC_ACCEPT_TERMS,
  RPC_DELETE_CONVERSATION,
  RPC_GET_TERMS_VERSION,
  RPC_GET_USAGE_INFO,
  RPC_GET_USER_STATUS,
  USER_AGENT,
  buildDeleteConversationRequest,
  encodeRequestMetadata,
} from "./robin-wire.mjs"
import { FlowError } from "./oauth.mjs"

export const TIER_BY_CODE = {
  1: "free",
  2: "pro",
  3: "ultra",
  4: "plus",
  5: "ultra_pro",
}

export const TIER_NAME_BY_CODE = {
  0: "TIER_UNSPECIFIED",
  1: "BASIC_USER",
  2: "TIER1",
  3: "TIER2",
  4: "LITE_USER",
  5: "TIER_PRO",
}

export const PLAN_LABEL_BY_TIER = {
  free: "Free",
  plus: "Google AI Plus",
  pro: "Google AI Pro",
  ultra: "Google AI Ultra",
  ultra_pro: "Google AI Ultra Pro",
}

export function isDeepExcludedTier(tier) {
  return tier === "free" || tier === "plus"
}

export function isConfirmedFree(sub) {
  return Boolean(sub && sub.source === "official" && sub.rpc === "GetUserStatus" && sub.status === "ok" && sub.tier === "free")
}

export function isConfirmedDeepExcluded(sub) {
  return Boolean(sub && sub.source === "official" && sub.rpc === "GetUserStatus" && sub.status === "ok" && isDeepExcludedTier(sub.tier))
}

export function buildSubscriptionRequest() {
  const meta = encodeRequestMetadata({
    clientType: 21,
    uiSource: 1,
    languageCode: "en",
    interfaceLanguageCode: "en",
    subscriptionTierCapability: true,
  })
  return fieldBytes(1, meta)
}

export function decodeSubscriptionResponse(payload) {
  let fields
  try {
    fields = parseProto(payload)
  } catch (err) {
    throw new FlowError("ROBIN_TIER_DECODE_FAIL", err.message, 502)
  }
  let tierF, forcedF
  try {
    tierF = findOne(fields, 21, WIRE_VARINT)
    forcedF = findOne(fields, 29, WIRE_VARINT)
  } catch (err) {
    throw new FlowError("ROBIN_TIER_DECODE_FAIL", err.message, 502)
  }

  const nowStr = new Date().toISOString()
  const info = {
    source: "official",
    provider: "robin-native",
    rpc: "GetUserStatus",
    status: "missing",
    tier: "unknown",
    nativeTier: null,
    nativeTierName: "",
    isForced: null,
    updatedAt: nowStr,
    lastAttemptAt: nowStr,
  }
  if (tierF) {
    let v
    try {
      v = scalarUint64(tierF)
    } catch {
      throw new FlowError("ROBIN_TIER_DECODE_FAIL", "invalid native tier varint", 502)
    }
    if (v > 0x7fffffffn) {
      throw new FlowError("ROBIN_TIER_DECODE_FAIL", "invalid native tier varint", 502)
    }
    const ti = Number(v)
    info.nativeTier = ti
    info.nativeTierName = TIER_NAME_BY_CODE[ti] ?? "UNRECOGNIZED"
    if (TIER_BY_CODE[ti]) {
      info.tier = TIER_BY_CODE[ti]
      info.status = "ok"
    }
  }
  if (forcedF) {
    let v
    try {
      v = scalarUint64(forcedF)
    } catch {
      throw new FlowError("ROBIN_TIER_DECODE_FAIL", "invalid isForced flag", 502)
    }
    if (v > 1n) {
      throw new FlowError("ROBIN_TIER_DECODE_FAIL", "invalid isForced flag", 502)
    }
    info.isForced = v === 1n
  }
  return info
}

export function decodeProtoTimestamp(data) {
  try {
    const fields = parseProto(data)
    const sf = findOne(fields, 1, WIRE_VARINT)
    if (!sf) return ""
    const secs = scalarUint64(sf)
    if (secs > 253402300799n) return ""
    let nanos = 0n
    try {
      const nf = findOne(fields, 2, WIRE_VARINT)
      if (nf) {
        nanos = scalarUint64(nf)
        if (nanos > 999999999n) return ""
      }
    } catch {}
    const ms = Number(secs) * 1000 + Math.floor(Number(nanos) / 1e6)
    const d = new Date(ms)
    return Number.isNaN(d.getTime()) ? "" : d.toISOString()
  } catch {
    return ""
  }
}

export function decodeUsageInfo(payload) {
  if (!payload || payload.length === 0) return []
  const root = parseProto(payload)
  const groups = findAll(root, 3)
  if (groups.length > 16) {
    throw new Error("quota: too many usage groups")
  }
  const out = []
  for (let gi = 0; gi < groups.length; gi++) {
    const grp = groups[gi]
    if (grp.wire !== WIRE_BYTES) throw new Error("quota: invalid usage group wire type")
    const gf = parseProto(grp.payload)
    let groupType = null
    try {
      const gtf = findOne(gf, 1, WIRE_VARINT)
      if (gtf) {
        const v = scalarUint64(gtf)
        if (v <= 0x7fffffffn) groupType = Number(v)
      }
    } catch {}
    const rows = findAll(gf, 2)
    if (rows.length > 32) throw new Error("quota: too many usage rows")
    for (let ri = 0; ri < rows.length; ri++) {
      const row = rows[ri]
      if (row.wire !== WIRE_BYTES) throw new Error("quota: invalid row wire type")
      const rf = parseProto(row.payload)
      const entry = {
        label: "",
        providerPercent: null,
        ratioMode: "consumed_ratio",
        providerTimestamp: "",
        resetKind: "quota_window_reset",
        groupType,
        sourcePath: `usage_rpc/group[${gi}]/slot[${ri}]`,
      }
      try {
        const tf = findOne(rf, 1, WIRE_BYTES)
        if (tf) entry.providerTimestamp = decodeProtoTimestamp(tf.payload)
      } catch {}
      try {
        const pf = findOne(rf, 2, WIRE_FIXED32)
        if (pf) {
          const val = float32Value(pf)
          if (val < 0 || val > 1) throw new Error("quota: invalid usage percentage float")
          entry.providerPercent = Math.round(val * 1000) / 10
        }
      } catch (err) {
        if (err?.message === "quota: invalid usage percentage float") throw err
      }
      try {
        const lf = findOne(rf, 3, WIRE_BYTES)
        if (lf && isValidUtf8(lf.payload)) entry.label = decodeUtf8Strict(lf.payload)
      } catch {}
      if (entry.label || entry.providerPercent !== null) {
        out.push(entry)
      }
    }
  }
  return out
}

export function decodePassiveQuota(fields) {
  const budgets = []
  const refills = []

  for (const f of findAll(fields, 20)) {
    if (f.wire !== WIRE_BYTES) continue
    let root
    try {
      root = parseProto(f.payload)
    } catch {
      continue
    }
    const items = findAll(root, 1)
    for (let i = 0; i < items.length; i++) {
      const r = items[i]
      if (r.wire !== WIRE_BYTES) continue
      let bf
      try {
        bf = parseProto(r.payload)
      } catch {
        continue
      }
      const b = {
        sourcePath: `gen_reply/budget[${i}]`,
        available: null,
        max: null,
        remainingPercent: null,
        providerPercent: null,
        unit: null,
        refillAt: "",
      }
      try {
        const uf = findOne(bf, 2, WIRE_VARINT)
        if (uf) {
          const v = scalarUint64(uf)
          if (v <= 0x7fffffffn) b.unit = Number(v)
        }
      } catch {}
      try {
        const pf = findOne(bf, 4, WIRE_VARINT)
        if (pf) {
          const v = scalarUint64(pf)
          if (v <= 100n) b.providerPercent = Number(v)
        }
      } catch {}
      try {
        const rf = findOne(bf, 5, WIRE_BYTES)
        if (rf) b.refillAt = decodeProtoTimestamp(rf.payload)
      } catch {}
      try {
        const af = findOne(bf, 7, WIRE_FIXED32)
        if (af) {
          const v = float32Value(af)
          if (v >= 0) b.available = v
        }
      } catch {}
      try {
        const mf = findOne(bf, 8, WIRE_FIXED32)
        if (mf) {
          const v = float32Value(mf)
          if (v >= 0) b.max = v
        }
      } catch {}
      if (b.available !== null && b.max !== null && b.max > 0 && b.available <= b.max) {
        b.remainingPercent = Math.round((b.available / b.max) * 1000) / 10
      }
      budgets.push(b)
    }
  }

  for (const f of findAll(fields, 29)) {
    if (f.wire !== WIRE_BYTES) continue
    let root
    try {
      root = parseProto(f.payload)
    } catch {
      continue
    }
    const items = findAll(root, 2)
    for (let i = 0; i < items.length; i++) {
      const r = items[i]
      if (r.wire !== WIRE_BYTES) continue
      let rf
      try {
        rf = parseProto(r.payload)
      } catch {
        continue
      }
      try {
        const tf = findOne(rf, 1, WIRE_BYTES)
        if (tf) {
          const ts = decodeProtoTimestamp(tf.payload)
          if (ts) {
            const entry = { sourcePath: `gen_reply/refill_notice[${i}]`, refillAt: ts, action: null }
            try {
              const af = findOne(rf, 2, WIRE_VARINT)
              if (af) {
                const v = scalarUint64(af)
                if (v <= 0x7fffffffn) entry.action = Number(v)
              }
            } catch {}
            refills.push(entry)
          }
        }
      } catch {}
    }
  }

  for (const f of findAll(fields, 33)) {
    if (f.wire !== WIRE_BYTES) continue
    let root
    try {
      root = parseProto(f.payload)
    } catch {
      continue
    }
    try {
      const tf = findOne(root, 6, WIRE_BYTES)
      if (tf) {
        const ts = decodeProtoTimestamp(tf.payload)
        if (ts) refills.push({ sourcePath: "gen_reply/window_reset", refillAt: ts })
      }
    } catch {}
    for (const dis of findAll(root, 4)) {
      if (dis.wire !== WIRE_BYTES) continue
      try {
        const df = parseProto(dis.payload)
        const tf = findOne(df, 2, WIRE_BYTES)
        if (tf) {
          const ts = decodeProtoTimestamp(tf.payload)
          if (ts) {
            const entry = { sourcePath: "gen_reply/mode_cooldown", refillAt: ts, featureMode: null }
            try {
              const mf = findOne(df, 1, WIRE_VARINT)
              if (mf) {
                const v = scalarUint64(mf)
                if (v <= 0x7fffffffn) entry.featureMode = Number(v)
              }
            } catch {}
            refills.push(entry)
          }
        }
      } catch {}
    }
  }

  if (budgets.length === 0 && refills.length === 0) return null
  const nowStr = new Date().toISOString()
  return {
    source: "official",
    provider: "robin-native",
    status: "ok",
    updatedAt: nowStr,
    remainingPercent: budgets.length === 1 && budgets[0].remainingPercent !== null ? budgets[0].remainingPercent : null,
    budgets,
    refills,
  }
}

export class RobinRPCClient {
  constructor({ origin = ROBIN_ORIGIN, connect } = {}) {
    this.origin = origin.replace(/\/+$/, "")
    this.connect = connect
  }

  async unaryRPC(accessToken, rpcPath, payload, timeoutMs = 10_000, signal) {
    const res = await grpcUnary({
      origin: this.origin,
      path: rpcPath,
      accessToken,
      payload,
      timeoutMs,
      userAgent: USER_AGENT,
      signal,
      ...(this.connect ? { connect: this.connect } : {}),
    })
    if (res.status === 429 || res.grpcStatus === 8) {
      throw new FlowError("ROBIN_RPC_THROTTLED", "rate limited", 429)
    }
    if (res.status === 401 || res.status === 403 || res.grpcStatus === 7 || res.grpcStatus === 16) {
      throw new FlowError("ROBIN_RPC_AUTH_FAIL", "auth rejected", res.status === 401 || res.grpcStatus === 16 ? 401 : 403)
    }
    if (res.status !== 200) {
      throw new FlowError("ROBIN_RPC_HTTP_ERR", `HTTP ${res.status}`, 502)
    }
    if (res.grpcStatus > 0) {
      if (res.grpcStatus === 9) {
        throw new FlowError("ROBIN_RPC_PRECONDITION", "precondition failed", 412)
      }
      throw new FlowError("ROBIN_RPC_REJECTED", `gRPC status ${res.grpcStatus}`, 502)
    }
    const dec = new StreamFrameDecoder(512 * 1024)
    let frames
    try {
      frames = dec.feed(res.body)
      dec.finish()
    } catch (err) {
      throw new FlowError("ROBIN_RPC_BAD_BODY", err?.message ?? String(err), 502)
    }
    return frames.length > 0 ? frames[0] : null
  }

  async fetchSubscription(accessToken, signal) {
    const reqBytes = buildSubscriptionRequest()
    const frame = await this.unaryRPC(accessToken, RPC_GET_USER_STATUS, reqBytes, 10_000, signal)
    if (!frame) {
      throw new FlowError("ROBIN_TIER_INCOMPLETE", "empty response", 502)
    }
    return decodeSubscriptionResponse(frame)
  }

  async fetchUsageInfo(accessToken, signal) {
    const nowStr = new Date().toISOString()
    const frame = await this.unaryRPC(accessToken, RPC_GET_USAGE_INFO, null, 10_000, signal)
    let rows
    try {
      rows = decodeUsageInfo(frame)
    } catch (err) {
      throw new FlowError("ROBIN_QUOTA_DECODE_FAIL", err?.message ?? String(err), 502)
    }
    return {
      source: "official",
      provider: "robin-native",
      status: rows.length > 0 ? "ok" : "missing",
      updatedAt: nowStr,
      lastAttemptAt: nowStr,
      usageRows: rows,
    }
  }

  async acceptMainTerms(accessToken, lang = "en", signal) {
    const meta = encodeRequestMetadata({
      clientType: 21,
      uiSource: 1,
      languageCode: lang,
      interfaceLanguageCode: lang,
    })
    const verReq = concatBytes(fieldString(1, lang), fieldBytes(2, meta))
    const verFrame = await this.unaryRPC(accessToken, RPC_GET_TERMS_VERSION, verReq, 10_000, signal)
    if (!verFrame) {
      throw new FlowError("ROBIN_TERMS_NO_VERSION", "empty terms version response", 502)
    }
    let vfs
    try {
      vfs = parseProto(verFrame)
    } catch {
      throw new FlowError("ROBIN_TERMS_BAD_REPLY", "invalid terms version payload", 502)
    }
    let verNo = 0
    let legacyVer = 0
    try {
      const f1 = findOne(vfs, 1, WIRE_VARINT)
      if (f1) verNo = Number(scalarUint64(f1))
    } catch {}
    try {
      const f2 = findOne(vfs, 2, WIRE_VARINT)
      if (f2) legacyVer = Number(scalarUint64(f2))
    } catch {}
    const targetVer = legacyVer > 0 ? legacyVer : verNo
    if (targetVer <= 0) {
      throw new FlowError("ROBIN_TERMS_NO_VERSION", "missing terms version", 502)
    }
    const nowMs = Date.now()
    const secs = Math.floor(nowMs / 1000)
    const nanos = (nowMs % 1000) * 1e6
    const tsParts = [fieldVarint(1, secs)]
    if (nanos > 0) tsParts.push(fieldVarint(2, nanos))
    const acceptBody = concatBytes(
      fieldString(4, USER_AGENT),
      fieldVarint(5, 21),
      fieldVarint(6, targetVer),
      fieldBytes(7, meta),
      fieldBytes(10, concatBytes(...tsParts)),
    )
    await this.unaryRPC(accessToken, RPC_ACCEPT_TERMS, acceptBody, 10_000, signal)
    return {
      status: "accepted",
      version: targetVer,
      legacyVersion: targetVer,
      acceptedAt: new Date(nowMs).toISOString(),
    }
  }

  async deleteConversation(accessToken, conversationID, signal) {
    const reqBytes = buildDeleteConversationRequest(conversationID)
    await this.unaryRPC(accessToken, RPC_DELETE_CONVERSATION, reqBytes, 5_000, signal)
  }
}

function resetSecsOf(iso) {
  if (!iso) return undefined
  const ms = Date.parse(iso)
  if (Number.isNaN(ms)) return undefined
  return Math.max(0, Math.floor((ms - Date.now()) / 1000))
}

/**
 * Formats Robin subscription & quota info into Magpie's auth.usage return shape.
 */
export function formatMagpieUsage({ subscription, quota, passiveQuota } = {}) {
  const plan = subscription?.tier && PLAN_LABEL_BY_TIER[subscription.tier] ? PLAN_LABEL_BY_TIER[subscription.tier] : undefined
  const windows = []

  const rows = Array.isArray(quota?.usageRows) ? quota.usageRows : []
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i]
    const w = {
      name: row.label || `Quota #${i + 1}`,
    }
    if (typeof row.providerPercent === "number" && Number.isFinite(row.providerPercent)) {
      w.used = Math.max(0, Math.min(100, row.providerPercent))
    } else {
      w.display = "No allowance reported"
    }
    if (row.providerTimestamp) {
      w.resetsAt = row.providerTimestamp
      const rs = resetSecsOf(row.providerTimestamp)
      if (rs !== undefined) w.resetSecs = rs
    }
    windows.push(w)
  }

  if (windows.length === 0 && Array.isArray(passiveQuota?.budgets) && passiveQuota.budgets.length > 0) {
    for (let i = 0; i < passiveQuota.budgets.length; i++) {
      const b = passiveQuota.budgets[i]
      const w = { name: passiveQuota.budgets.length === 1 ? "Quota" : `Budget #${i + 1}` }
      if (typeof b.remainingPercent === "number") {
        w.used = Math.max(0, Math.min(100, Math.round((100 - b.remainingPercent) * 10) / 10))
      } else if (typeof b.providerPercent === "number") {
        w.used = Math.max(0, Math.min(100, 100 - b.providerPercent))
      }
      if (b.refillAt) {
        w.resetsAt = b.refillAt
        const rs = resetSecsOf(b.refillAt)
        if (rs !== undefined) w.resetSecs = rs
      }
      windows.push(w)
    }
  }

  return {
    ...(plan ? { plan } : {}),
    signIn: "kept",
    windows,
  }
}

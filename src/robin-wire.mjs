// RobinService protobuf wire encoders and decoders.
// Ported faithfully from Robin2API (internal/wire/robin.go).

import { randomUUID } from "node:crypto"
import {
  MAX_MESSAGE_BYTES,
  WIRE_BYTES,
  WIRE_VARINT,
  concatBytes,
  decodeUtf8Strict,
  encodeVarint,
  fieldBytes,
  fieldString,
  fieldVarint,
  findAll,
  findOne,
  isValidUtf8,
  parseProto,
  scalarUint64,
} from "./proto.mjs"
import { frameGRPC } from "./grpc.mjs"

export const ROBIN_ORIGIN = "https://robinfrontend-pa.googleapis.com"
export const RPC_PROCESS_QUERY = "/assistant.mobile.robin.RobinService/ProcessQuery"
export const RPC_GET_USER_STATUS = "/assistant.mobile.robin.RobinService/GetUserStatus"
export const RPC_GET_USAGE_INFO = "/assistant.mobile.robin.RobinService/GetUsageInfo"
export const RPC_GET_TERMS_VERSION = "/assistant.mobile.robin.RobinService/GetTermsOfServiceVersion"
export const RPC_ACCEPT_TERMS = "/assistant.mobile.robin.RobinService/AcceptTermsOfService"
export const RPC_DELETE_CONVERSATION = "/assistant.mobile.robin.RobinService/DeleteConversation"

export const ROBIN_COMPAT_VERSION = "1.135.1.1291"
export const USER_AGENT = "Robin2API/1.0"

export const CAPABILITY_USER_TIER = 529
export const CAPABILITY_CLIENT_TOOLS = 668
export const CAPABILITY_CLIENT_FN_CALL = 669

export const MAX_IMAGE_ATTACHMENTS = 256
export const MAX_CONTINUATION_BYTES = 64 * 1024
export const MAX_CONVERSATION_ID_LEN = 256

export function defaultMetadata() {
  return {
    clientType: 21,
    languageCode: "en",
    interfaceLanguageCode: "en",
    clientVersion: ROBIN_COMPAT_VERSION,
    clientInstanceID: randomUUID(),
    triggerType: 1,
    uiSource: 1,
    clientFunctionCapabilities: false,
    subscriptionTierCapability: false,
  }
}

export function encodeRequestMetadata(meta) {
  if (meta.clientType > 255 || meta.clientType < 0) {
    throw new Error("wire: invalid clientType")
  }
  const parts = []
  if (meta.triggerType !== undefined && meta.triggerType !== null) {
    parts.push(fieldBytes(1, fieldVarint(1, meta.triggerType)))
  }
  if (meta.interfaceLanguageCode) {
    parts.push(fieldBytes(2, fieldString(1, meta.interfaceLanguageCode)))
  }
  if (meta.clientVersion) {
    parts.push(fieldBytes(3, fieldString(1, meta.clientVersion)))
  }
  parts.push(fieldVarint(4, meta.clientType))
  if (meta.languageCode) {
    parts.push(fieldString(7, meta.languageCode))
  }
  if (meta.uiSource !== undefined && meta.uiSource !== null) {
    parts.push(fieldVarint(5, meta.uiSource))
  }
  const caps = []
  if (meta.subscriptionTierCapability) {
    caps.push(encodeVarint(CAPABILITY_USER_TIER))
  }
  if (meta.clientFunctionCapabilities) {
    caps.push(encodeVarint(CAPABILITY_CLIENT_TOOLS))
    caps.push(encodeVarint(CAPABILITY_CLIENT_FN_CALL))
  }
  if (caps.length > 0) {
    parts.push(fieldBytes(6, fieldBytes(2, concatBytes(...caps))))
  }
  if (meta.clientInstanceID) {
    parts.push(fieldString(23, meta.clientInstanceID))
  }
  return concatBytes(...parts)
}

function mimeExtension(mime) {
  switch (mime) {
    case "image/png":
      return "png"
    case "image/jpeg":
      return "jpg"
    case "image/webp":
      return "webp"
    default:
      return null
  }
}

function validateBlobID(id) {
  if (typeof id !== "string" || !id || id.length > 4096) return false
  for (let i = 0; i < id.length; i++) {
    const c = id.charCodeAt(i)
    if (c <= 0x20 || c === 0x7f) return false
  }
  return true
}

export function buildClientGenerate(opts) {
  const images = opts.images ?? []
  if (images.length > MAX_IMAGE_ATTACHMENTS) {
    throw new Error("wire: too many image attachments")
  }
  if (opts.allowNativeTools && images.length > 0) {
    throw new Error("wire: native tools cannot combine with image attachments")
  }

  const queryParts = [fieldString(1, opts.userText ?? "")]
  for (let i = 0; i < images.length; i++) {
    const img = images[i]
    const ext = mimeExtension(img.mimeType)
    if (!ext || !validateBlobID(img.blobID)) {
      throw new Error("wire: invalid image blob attachment")
    }
    const blob = concatBytes(
      fieldString(1, img.blobID),
      fieldVarint(2, 1),
      fieldString(3, img.mimeType),
      fieldVarint(4, 1),
    )
    const att = concatBytes(fieldBytes(1, blob), fieldString(2, `image-${i + 1}.${ext}`))
    queryParts.push(fieldBytes(3, att))
  }

  const fields = []
  fields.push(fieldBytes(1, concatBytes(...queryParts)))

  if (opts.identifiers) {
    const ids = []
    if (opts.identifiers.conversationID) ids.push(fieldString(1, opts.identifiers.conversationID))
    if (opts.identifiers.parentRequestID) ids.push(fieldString(2, opts.identifiers.parentRequestID))
    if (opts.identifiers.parentResponseID) ids.push(fieldString(3, opts.identifiers.parentResponseID))
    if (ids.length > 0) {
      fields.push(fieldBytes(4, concatBytes(...ids)))
    }
  }

  fields.push(fieldVarint(5, 1))

  const meta = opts.metadata ?? defaultMetadata()
  fields.push(fieldBytes(13, encodeRequestMetadata(meta)))

  const disableNative = opts.allowNativeTools ? 0 : 1
  fields.push(fieldVarint(15, disableNative))

  if (opts.systemText) {
    fields.push(fieldBytes(29, fieldString(4, opts.systemText)))
  }

  if (opts.temporaryChat) {
    fields.push(fieldVarint(31, 1))
  }

  // Policy flags: disable overage billing (55=0), toggle smart routing (56).
  fields.push(fieldVarint(55, 0))
  fields.push(fieldVarint(56, opts.smartModelSelection ? 1 : 0))

  if (opts.modeCategory !== undefined && opts.modeCategory !== null) {
    if (opts.modeCategory < 0 || opts.modeCategory > 255) {
      throw new Error("wire: invalid mode category")
    }
    fields.push(fieldVarint(47, opts.modeCategory))
  }
  if (opts.thinkingLevel !== undefined && opts.thinkingLevel !== null) {
    if (opts.thinkingLevel < 0 || opts.thinkingLevel > 4) {
      throw new Error("wire: invalid thinking level")
    }
    fields.push(fieldVarint(48, opts.thinkingLevel))
  }

  const out = concatBytes(...fields)
  if (out.length > MAX_MESSAGE_BYTES) {
    throw new Error("wire: ClientGenerateRequest exceeds 16 MiB")
  }
  return out
}

export function buildTurnWire(opts) {
  const turnSequence = opts.turnSequence || 1
  const meta = opts.metadata ?? defaultMetadata()
  const metaBytes = encodeRequestMetadata(meta)
  const template = buildClientGenerate({ ...opts, metadata: meta })

  const initParts = [fieldBytes(1, metaBytes)]
  if (opts.continuation && opts.continuation.length > 0) {
    if (opts.continuation.length > MAX_CONTINUATION_BYTES) {
      throw new Error("wire: continuation token exceeds budget")
    }
    initParts.push(fieldBytes(6, opts.continuation))
  }
  initParts.push(fieldBytes(1001, fieldBytes(1, template)))
  initParts.push(fieldBytes(1004, new Uint8Array(0)))

  const frame1Body = concatBytes(fieldVarint(1, turnSequence), fieldBytes(1000, concatBytes(...initParts)))
  const frame1 = frameGRPC(frame1Body)

  const frame2Body = concatBytes(fieldVarint(1, 1), fieldBytes(1007, fieldString(1, opts.userText ?? "")))
  const frame2 = frameGRPC(frame2Body)

  const frame3Body = concatBytes(fieldVarint(1, 1), fieldBytes(1007, fieldBytes(2, new Uint8Array(0))))
  const frame3 = frameGRPC(frame3Body)

  const combined = concatBytes(frame1, frame2, frame3)
  if (combined.length > MAX_MESSAGE_BYTES) {
    throw new Error("wire: combined turn payload exceeds 16 MiB")
  }
  return combined
}

export function decodeContinuationFrame(frameBytes) {
  if (frameBytes.length > MAX_MESSAGE_BYTES) {
    throw new Error("wire: frame exceeds budget")
  }
  const outer = parseProto(frameBytes)
  const ext = findOne(outer, 1014, WIRE_BYTES)
  if (!ext) return null
  const wrapper = parseProto(ext.payload)
  const raw = findOne(wrapper, 1, WIRE_BYTES)
  if (!raw || raw.payload.length === 0 || raw.payload.length > MAX_CONTINUATION_BYTES) {
    return null
  }
  const ids = parseProto(raw.payload)
  const convField = findOne(ids, 1, WIRE_BYTES)
  if (!convField || !isValidUtf8(convField.payload)) {
    return null
  }
  const conversationID = decodeUtf8Strict(convField.payload)
  if (!conversationID || conversationID.length > MAX_CONVERSATION_ID_LEN) {
    return null
  }
  let sessionContinuationToken = new Uint8Array(0)
  try {
    const tokField = findOne(ids, 2, WIRE_BYTES)
    if (tokField) sessionContinuationToken = new Uint8Array(tokField.payload)
  } catch {}
  return {
    conversationID,
    sessionContinuationToken,
    rawBytes: new Uint8Array(raw.payload),
  }
}

export function decodeGenerateFrame(frameBytes) {
  if (frameBytes.length > MAX_MESSAGE_BYTES) {
    throw new Error("wire: response frame exceeds budget")
  }
  const outer = parseProto(frameBytes)
  const wrapper = findOne(outer, 1003, WIRE_BYTES)
  if (!wrapper) return null
  const wrapperFields = parseProto(wrapper.payload)
  const clientField = findOne(wrapperFields, 1, WIRE_BYTES)
  if (!clientField) return null
  const fields = parseProto(clientField.payload)

  const out = {
    responseID: "",
    text: "",
    hasText: false,
    conversationID: "",
    requestID: "",
    completed: false,
    fallback: null,
    attribution: "",
    downgradeCode: null,
    resolvedModeCategory: null,
    thinkingLevel: null,
    modeVariantID: "",
    routingVariantID: "",
    hasToolOperations: findAll(fields, 7).length > 0,
    shape: {
      shareableTextBytes: 0,
      thoughtsPresent: false,
      thoughtBytes: 0,
      structuredPresent: false,
      refusalPresent: false,
      completenessState: null,
    },
    rawClientBytes: clientField.payload,
    parsedClientFields: fields,
  }

  try {
    if (findOne(fields, 13, WIRE_BYTES)) out.shape.refusalPresent = true
  } catch {}
  try {
    if (findOne(fields, 17, WIRE_BYTES)) out.shape.refusalPresent = true
  } catch {}

  const idsField = findOne(fields, 2, WIRE_BYTES)
  if (idsField) {
    const idFields = parseProto(idsField.payload)
    const c = findOne(idFields, 1, WIRE_BYTES)
    if (c && isValidUtf8(c.payload)) out.conversationID = decodeUtf8Strict(c.payload)
    const r = findOne(idFields, 2, WIRE_BYTES)
    if (r && isValidUtf8(r.payload)) out.requestID = decodeUtf8Strict(r.payload)
  }

  const modelField = findOne(fields, 1, WIRE_BYTES)
  if (modelField) {
    const mf = parseProto(modelField.payload)
    const rid = findOne(mf, 1, WIRE_BYTES)
    if (rid) {
      if (rid.payload.length > 4096 || !isValidUtf8(rid.payload)) {
        throw new Error("wire: invalid responseId")
      }
      out.responseID = decodeUtf8Strict(rid.payload)
    }
    const disp = findOne(mf, 2, WIRE_BYTES)
    if (disp) {
      const df = parseProto(disp.payload)
      const txt = findOne(df, 1, WIRE_BYTES)
      if (txt) {
        if (!isValidUtf8(txt.payload)) {
          throw new Error("wire: invalid UTF-8 in model text")
        }
        out.text = decodeUtf8Strict(txt.payload)
        out.hasText = true
      }
    }
    try {
      const sh = findOne(mf, 7, WIRE_BYTES)
      if (sh) out.shape.shareableTextBytes = sh.payload.length
    } catch {}
    try {
      const th = findOne(mf, 12, WIRE_BYTES)
      if (th) {
        const tf = parseProto(th.payload)
        let tBytes = 0
        try {
          const tt = findOne(tf, 1, WIRE_BYTES)
          if (tt) tBytes += tt.payload.length
        } catch {}
        for (const item of tf) {
          if (item.number === 3 && item.wire === WIRE_BYTES) {
            tBytes += item.payload.length
          }
        }
        out.shape.thoughtBytes += tBytes
        if (tBytes > 0) out.shape.thoughtsPresent = true
      }
    } catch {}
    for (const item of mf) {
      if (item.number === 16 && item.wire === WIRE_BYTES) {
        out.shape.thoughtBytes += item.payload.length
      }
      if ([4, 5, 13, 21, 23, 24, 25].includes(item.number) && item.payload.length > 0) {
        out.shape.structuredPresent = true
      }
    }
    try {
      const cf = findOne(mf, 19, WIRE_VARINT)
      if (cf) {
        const cv = scalarUint64(cf)
        if (cv <= 0x7fffffffn) out.shape.completenessState = Number(cv)
      }
    } catch {}
  }

  const f9 = findOne(fields, 9, WIRE_VARINT)
  if (f9) {
    const v = scalarUint64(f9)
    if (v > 1n) throw new Error("wire: invalid completed flag")
    out.completed = v === 1n
  }

  const f11 = findOne(fields, 11, WIRE_VARINT)
  if (f11) {
    const v = scalarUint64(f11)
    if (v > 1n) throw new Error("wire: invalid fallback flag")
    out.fallback = Number(v)
  }

  const f30 = findOne(fields, 30, WIRE_BYTES)
  if (f30) {
    if (f30.payload.length > 4096 || !isValidUtf8(f30.payload)) {
      throw new Error("wire: invalid attribution string")
    }
    out.attribution = decodeUtf8Strict(f30.payload)
  }

  const f31 = findOne(fields, 31, WIRE_VARINT)
  if (f31) {
    out.downgradeCode = Number(scalarUint64(f31))
  }

  try {
    const f39 = findOne(fields, 39, WIRE_BYTES)
    if (f39 && isValidUtf8(f39.payload)) out.modeVariantID = decodeUtf8Strict(f39.payload)
  } catch {}
  try {
    const f40 = findOne(fields, 40, WIRE_BYTES)
    if (f40 && isValidUtf8(f40.payload)) out.routingVariantID = decodeUtf8Strict(f40.payload)
  } catch {}

  const f41 = findOne(fields, 41, WIRE_VARINT)
  if (f41) {
    out.resolvedModeCategory = Number(scalarUint64(f41))
  }

  const f42 = findOne(fields, 42, WIRE_VARINT)
  if (f42) {
    out.thinkingLevel = Number(scalarUint64(f42))
  }

  return out
}

export function buildDeleteConversationRequest(conversationID) {
  if (!conversationID || conversationID.length > MAX_CONVERSATION_ID_LEN || /[\s\r\n]/.test(conversationID)) {
    throw new Error("wire: invalid conversation ID")
  }
  return fieldString(1, conversationID)
}

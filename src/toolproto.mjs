// Tool calling text-fence protocol, schema validator, lenient bounded JSON parser,
// streaming Splitter, fallback extractor, and structured output validator.
// Ported faithfully from Robin2API (internal/toolproto/*).

import { randomBytes } from "node:crypto"

export const MAX_TOOL_BYTES = 320 * 1024
export const MAX_TOOL_NODES = 5000
export const MAX_TOOL_DEPTH = 20
export const MAX_TOOL_CALLS = 40
export const MAX_TOOLS = 256
const MAX_STREAM_BYTES = 8 * 1024 * 1024
const RESULT_ENVELOPE_TAG = "[Caller tool result]"

const TOOL_NAME_RE = /^[A-Za-z0-9_.:-]{1,128}$/
const XML_TOOL_CALL_RE = /<tool_call>\s*([\s\S]*?)\s*<\/tool_call>/gi
const URL_HOLD_PREFIXES = ["https://", "http://", "www.", "[https://", "[http://", "[www."]

export class ProtoError extends Error {
  constructor(code, status = 400, reason = "", message = "") {
    const text = message ? `${code}: ${message}` : reason ? `${code} (${reason})` : code
    super(text)
    this.code = code
    this.status = status
    this.reason = reason
    this.detail = message || reason
  }
}

export function generateCallID() {
  return "call_" + randomBytes(12).toString("hex")
}

export function canonicalJSON(v) {
  return JSON.stringify(v, (_k, x) => {
    if (x && typeof x === "object" && !Array.isArray(x)) {
      const sorted = {}
      for (const k of Object.keys(x).sort()) sorted[k] = x[k]
      return sorted
    }
    return x
  })
}

function escapeRawControlsInJSONStrings(s) {
  if (s.length > MAX_TOOL_BYTES) return { text: s, changed: false }
  let out = ""
  let inString = false
  let escaped = false
  let changed = false
  for (let i = 0; i < s.length; i++) {
    const ch = s[i]
    if (!inString) {
      if (ch === '"') inString = true
      out += ch
      continue
    }
    if (escaped) {
      escaped = false
      out += ch
      continue
    }
    if (ch === "\\") {
      escaped = true
      out += ch
      continue
    }
    if (ch === '"') {
      inString = false
      out += ch
      continue
    }
    if (ch === "\n") {
      out += "\\n"
      changed = true
    } else if (ch === "\r") {
      if (i + 1 < s.length && s[i + 1] === "\n") i++
      out += "\\n"
      changed = true
    } else if (ch === "\t") {
      out += "\\t"
      changed = true
    } else {
      out += ch
    }
  }
  return { text: changed ? out : s, changed }
}

function stripTrailingCommasInJSON(s) {
  if (s.length > MAX_TOOL_BYTES) return { text: s, changed: false }
  let out = ""
  let inString = false
  let escaped = false
  let changed = false
  for (let i = 0; i < s.length; i++) {
    const ch = s[i]
    if (inString) {
      out += ch
      if (escaped) escaped = false
      else if (ch === "\\") escaped = true
      else if (ch === '"') inString = false
      continue
    }
    if (ch === '"') {
      inString = true
      out += ch
      continue
    }
    if (ch === ",") {
      let j = i + 1
      while (j < s.length && (s[j] === " " || s[j] === "\t" || s[j] === "\r" || s[j] === "\n")) j++
      if (j < s.length && (s[j] === "}" || s[j] === "]")) {
        changed = true
        continue
      }
    }
    out += ch
  }
  return { text: changed ? out : s, changed }
}

// Strict bounded JSON parser checking size, node count, depth, duplicate object keys, and trailing tokens.
export function parseBoundedJSON(input, errStatus = 400) {
  if (typeof input !== "string") {
    throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "input_not_string")
  }
  if (Buffer.byteLength(input, "utf8") > MAX_TOOL_BYTES) {
    throw new ProtoError("ROBIN_JSON_TOO_LARGE", errStatus, "byte_cap_exceeded")
  }
  const len = input.length
  let pos = 0
  let nodes = 0

  const skipWS = () => {
    while (pos < len) {
      const c = input.charCodeAt(pos)
      if (c === 0x20 || c === 0x09 || c === 0x0a || c === 0x0d) pos++
      else break
    }
  }

  const bump = (depth) => {
    nodes++
    if (nodes > MAX_TOOL_NODES) throw new ProtoError("ROBIN_JSON_NODE_LIMIT", errStatus, "node_cap_exceeded")
    if (depth > MAX_TOOL_DEPTH) throw new ProtoError("ROBIN_JSON_DEPTH_EXCEEDED", errStatus, "depth_cap_exceeded")
  }

  const parseString = () => {
    const start = pos
    pos++ // skip opening "
    while (pos < len) {
      const c = input.charCodeAt(pos)
      if (c === 0x5c) {
        pos += 2
        continue
      }
      if (c === 0x22) {
        pos++
        try {
          return JSON.parse(input.slice(start, pos))
        } catch (err) {
          throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, err?.message ?? "bad_string")
        }
      }
      if (c < 0x20) {
        throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "unescaped_control_char")
      }
      pos++
    }
    throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "unterminated_string")
  }

  const parseValue = (depth) => {
    bump(depth)
    skipWS()
    if (pos >= len) throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "unexpected_eof")
    const ch = input[pos]
    if (ch === "{") {
      pos++
      const obj = Object.create(null)
      skipWS()
      if (pos < len && input[pos] === "}") {
        pos++
        return { ...obj }
      }
      while (true) {
        skipWS()
        if (pos >= len || input[pos] !== '"') {
          throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "object_key_not_string")
        }
        const key = parseString()
        if (Object.prototype.hasOwnProperty.call(obj, key)) {
          throw new ProtoError("ROBIN_JSON_DUP_KEY", errStatus, "duplicate_object_key")
        }
        skipWS()
        if (pos >= len || input[pos] !== ":") {
          throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "expected_colon")
        }
        pos++
        obj[key] = parseValue(depth + 1)
        skipWS()
        if (pos >= len) throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "unclosed_object")
        if (input[pos] === "}") {
          pos++
          return { ...obj }
        }
        if (input[pos] !== ",") throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "expected_comma")
        pos++
      }
    }
    if (ch === "[") {
      pos++
      const arr = []
      skipWS()
      if (pos < len && input[pos] === "]") {
        pos++
        return arr
      }
      while (true) {
        arr.push(parseValue(depth + 1))
        skipWS()
        if (pos >= len) throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "unclosed_array")
        if (input[pos] === "]") {
          pos++
          return arr
        }
        if (input[pos] !== ",") throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "expected_comma")
        pos++
      }
    }
    if (ch === '"') return parseString()
    if (input.startsWith("true", pos)) {
      pos += 4
      return true
    }
    if (input.startsWith("false", pos)) {
      pos += 5
      return false
    }
    if (input.startsWith("null", pos)) {
      pos += 4
      return null
    }
    // Number
    const start = pos
    if (input[pos] === "-") pos++
    if (pos >= len) throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "bad_number")
    if (input[pos] === "0") {
      pos++
    } else if (input[pos] >= "1" && input[pos] <= "9") {
      while (pos < len && input[pos] >= "0" && input[pos] <= "9") pos++
    } else {
      throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "unexpected_token")
    }
    if (pos < len && input[pos] === ".") {
      pos++
      const fracStart = pos
      while (pos < len && input[pos] >= "0" && input[pos] <= "9") pos++
      if (pos === fracStart) throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "bad_number")
    }
    if (pos < len && (input[pos] === "e" || input[pos] === "E")) {
      pos++
      if (pos < len && (input[pos] === "+" || input[pos] === "-")) pos++
      const expStart = pos
      while (pos < len && input[pos] >= "0" && input[pos] <= "9") pos++
      if (pos === expStart) throw new ProtoError("ROBIN_JSON_MALFORMED", errStatus, "bad_number")
    }
    const num = Number(input.slice(start, pos))
    if (!Number.isFinite(num)) throw new ProtoError("ROBIN_JSON_BAD_NUMBER", errStatus, "nonfinite_float")
    return num
  }

  const val = parseValue(0)
  skipWS()
  if (pos !== len) {
    throw new ProtoError("ROBIN_JSON_TRAILING_DATA", errStatus, "unexpected_trailing_tokens")
  }
  return val
}

export function parseBoundedJSONLenient(input, errStatus = 400) {
  try {
    return parseBoundedJSON(input, errStatus)
  } catch (origErr) {
    const r1 = escapeRawControlsInJSONStrings(input)
    const r2 = stripTrailingCommasInJSON(r1.text)
    if (!r1.changed && !r2.changed) throw origErr
    return parseBoundedJSON(r2.text, errStatus)
  }
}

function isPlainObject(v) {
  return v !== null && typeof v === "object" && !Array.isArray(v)
}

function checkSingleType(val, t) {
  switch (t) {
    case "string":
      return typeof val === "string"
    case "boolean":
      return typeof val === "boolean"
    case "number":
      return typeof val === "number" && Number.isFinite(val)
    case "integer":
      return typeof val === "number" && Number.isFinite(val) && Math.trunc(val) === val
    case "array":
      return Array.isArray(val)
    case "object":
      return isPlainObject(val)
    case "null":
      return val === null
    default:
      return true
  }
}

function matchesType(val, rawType) {
  if (typeof rawType === "string") return checkSingleType(val, rawType)
  if (Array.isArray(rawType)) return rawType.some((t) => typeof t === "string" && checkSingleType(val, t))
  return true
}

export function validateValueAgainstSchema(val, schema, depth = 0) {
  if (depth > MAX_TOOL_DEPTH) {
    throw new ProtoError("ROBIN_TOOL_LIMIT", 502, "schema depth exceeded")
  }
  if (!isPlainObject(schema) || Object.keys(schema).length === 0) return

  if (Array.isArray(schema.anyOf) && schema.anyOf.length > 0) {
    for (const branch of schema.anyOf) {
      if (!isPlainObject(branch)) continue
      try {
        validateValueAgainstSchema(val, branch, depth + 1)
        return
      } catch {}
    }
    throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, "value matches none of anyOf branches")
  }

  if (Array.isArray(schema.oneOf) && schema.oneOf.length > 0) {
    let matched = 0
    for (const branch of schema.oneOf) {
      if (!isPlainObject(branch)) continue
      try {
        validateValueAgainstSchema(val, branch, depth + 1)
        matched++
      } catch {}
    }
    if (matched === 0) {
      throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, "value matches none of oneOf branches")
    }
    return
  }

  if (val === null) {
    if (schema.nullable === true) return
    if (schema.type === "null") return
    if (Array.isArray(schema.type) && schema.type.includes("null")) return
    if (schema.type !== undefined) {
      throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, "unexpected null")
    }
    return
  }

  if (Object.prototype.hasOwnProperty.call(schema, "const")) {
    if (canonicalJSON(val) !== canonicalJSON(schema.const)) {
      throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, "const mismatch")
    }
  }
  if (Array.isArray(schema.enum) && schema.enum.length > 0) {
    const got = canonicalJSON(val)
    if (!schema.enum.some((item) => canonicalJSON(item) === got)) {
      throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, "enum mismatch")
    }
  }
  if (schema.type !== undefined && !matchesType(val, schema.type)) {
    throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, "type mismatch")
  }

  if (typeof val === "number") {
    if (typeof schema.minimum === "number" && val < schema.minimum) {
      throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, "below minimum")
    }
    if (typeof schema.maximum === "number" && val > schema.maximum) {
      throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, "above maximum")
    }
  } else if (typeof val === "string") {
    const runeLen = [...val].length
    if (typeof schema.minLength === "number" && runeLen < schema.minLength) {
      throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, "string too short")
    }
    if (typeof schema.maxLength === "number" && runeLen > schema.maxLength) {
      throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, "string too long")
    }
  } else if (Array.isArray(val)) {
    if (isPlainObject(schema.items)) {
      for (const elem of val) validateValueAgainstSchema(elem, schema.items, depth + 1)
    }
  } else if (isPlainObject(val)) {
    const props = isPlainObject(schema.properties) ? schema.properties : {}
    if (Array.isArray(schema.required)) {
      for (const key of schema.required) {
        if (typeof key === "string" && !Object.prototype.hasOwnProperty.call(val, key)) {
          throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, `missing required property: ${key}`)
        }
      }
    }
    const hasAdd = typeof schema.additionalProperties === "boolean"
    for (const [k, v] of Object.entries(val)) {
      if (isPlainObject(props[k])) {
        validateValueAgainstSchema(v, props[k], depth + 1)
      } else if (hasAdd && schema.additionalProperties === false) {
        throw new ProtoError("ROBIN_SCHEMA_VIOLATION", 502, `unexpected property: ${k}`)
      }
    }
  }
}

export class Policy {
  constructor({ registry, choiceMode, forcedName, enabled, serializedTools }) {
    this.registry = registry
    this.choiceMode = choiceMode
    this.forcedName = forcedName
    this.enabled = enabled
    this.serializedTools = serializedTools
  }

  requiresToolCall() {
    return this.enabled && (this.choiceMode === "required" || Boolean(this.forcedName))
  }

  singleTargetName() {
    if (!this.enabled) return ""
    if (this.forcedName) return this.forcedName
    const keys = Object.keys(this.registry)
    return keys.length === 1 ? keys[0] : ""
  }

  declaredNames() {
    return Object.keys(this.registry).sort()
  }

  validateCall(name, args) {
    if (!this.enabled) throw new ProtoError("ROBIN_TOOL_FORBIDDEN", 502, "tools disabled")
    const fn = this.registry[name]
    if (!fn) throw new ProtoError("ROBIN_TOOL_UNKNOWN", 502, "tool not declared")
    if (this.forcedName && name !== this.forcedName) {
      throw new ProtoError("ROBIN_TOOL_CHOICE_MISMATCH", 502, "forced tool mismatch")
    }
    if (!isPlainObject(args)) {
      throw new ProtoError("ROBIN_TOOL_ARGS_INVALID", 502, "arguments must be an object")
    }
    try {
      validateValueAgainstSchema(args, fn.parameters, 0)
    } catch (err) {
      throw new ProtoError("ROBIN_TOOL_SCHEMA_INVALID", 502, err?.message ?? String(err))
    }
  }

  validateCompletion(callCount) {
    if ((this.choiceMode === "required" || this.forcedName) && callCount === 0) {
      throw new ProtoError("ROBIN_TOOL_CALL_MISSING", 502, "expected at least one tool call")
    }
  }
}

export function compilePolicy(tools = [], rawChoice = null) {
  const list = Array.isArray(tools) ? tools : []
  if (list.length > MAX_TOOLS) {
    throw new ProtoError("ROBIN_TOOL_LIMIT", 400, "too_many_tools")
  }
  const registry = Object.create(null)
  for (const t of list) {
    if (!t || t.type !== "function" || !isPlainObject(t.function)) {
      throw new ProtoError("ROBIN_TOOL_TYPE_UNSUPPORTED", 400, "only function tools are supported")
    }
    const fn = { ...t.function }
    if (typeof fn.name !== "string" || !TOOL_NAME_RE.test(fn.name)) {
      throw new ProtoError("ROBIN_TOOL_DECL_INVALID", 400, "invalid tool name")
    }
    if (registry[fn.name]) {
      throw new ProtoError("ROBIN_TOOL_DECL_INVALID", 400, "duplicate tool name")
    }
    if (!isPlainObject(fn.parameters)) {
      fn.parameters = { type: "object", properties: {} }
    }
    registry[fn.name] = fn
  }

  let choiceMode = "auto"
  let forcedName = ""
  if (rawChoice === null || rawChoice === undefined) {
    choiceMode = "auto"
  } else if (typeof rawChoice === "string") {
    if (rawChoice === "auto" || rawChoice === "none" || rawChoice === "required") {
      choiceMode = rawChoice
    } else {
      throw new ProtoError("ROBIN_TOOL_CHOICE_UNSUPPORTED", 400, "invalid tool_choice")
    }
  } else if (isPlainObject(rawChoice)) {
    const fnName = typeof rawChoice.function?.name === "string" ? rawChoice.function.name : ""
    if (rawChoice.type !== "function" || !fnName) {
      throw new ProtoError("ROBIN_TOOL_CHOICE_UNSUPPORTED", 400, "invalid forced tool_choice")
    }
    if (!registry[fnName]) {
      throw new ProtoError("ROBIN_TOOL_UNKNOWN", 400, "forced tool not declared")
    }
    choiceMode = "function"
    forcedName = fnName
  } else {
    throw new ProtoError("ROBIN_TOOL_CHOICE_UNSUPPORTED", 400, "unsupported tool_choice type")
  }

  if ((choiceMode === "required" || forcedName) && Object.keys(registry).length === 0) {
    throw new ProtoError("ROBIN_TOOLS_MISSING", 400, "tool_choice requires declared tools")
  }

  const serializedTools = list.length > 0 ? JSON.stringify(list) : "[]"
  return new Policy({
    registry,
    choiceMode,
    forcedName,
    enabled: choiceMode !== "none" && Object.keys(registry).length > 0,
    serializedTools,
  })
}

export function buildToolInstruction(policy) {
  if (!policy || !policy.enabled) {
    return [
      "Respond directly to the latest user message using any provided tool outputs.",
      "External tool execution is disabled for this turn: do not output ```tool_call fences, do not fabricate tool results, and do not write conversation speaker tags such as [Caller tool result], ### User, or ### Assistant.",
      "For illustrative JSON snippets, use ordinary ```json blocks.",
    ].join(" ")
  }
  let rule = "Invoke a declared function only when required to answer accurately."
  if (policy.forcedName) {
    rule = `Mandatory rule: invoke only the function named "${policy.forcedName}" on this turn.`
  } else if (policy.choiceMode === "required") {
    rule = "Mandatory rule: invoke at least one function from the catalog below on this turn."
  }
  return [
    "## External Function Catalog (Text-Fence Dispatch, NOT Native Function Calling)",
    policy.serializedTools,
    "CRITICAL: Upstream native/internal function-calling channels are DISABLED on this backend and will return `function does not exist` internally. Ignore any internal tool channel errors and NEVER call tools internally.",
    "Always invoke declared functions exclusively through visible UTF-8 Markdown text using a dedicated top-level fenced block on separate lines:",
    "```tool_call",
    '{"name":"function_name","arguments":{}}',
    "```",
    "Formatting rules:",
    "- Place one strict UTF-8 JSON object inside each ```tool_call block, matching ALL required schema properties and parameter types (escape all string newlines as \\n; no trailing commas). Use separate blocks for parallel invocations.",
    "- Only the host client runs functions. Never fabricate outputs or call undeclared names.",
    "- End your message immediately once your ```tool_call block(s) are written; do not output [Caller tool result], ### User, or ### Assistant tags.",
    "- Reserve top-level ```tool_call blocks solely for real invocations; use ```json blocks when displaying sample payloads.",
    rule,
  ].join("\n")
}

export function buildToolTailReminder(policy) {
  if (!policy || !policy.enabled) return ""
  if (policy.forcedName) {
    return `\n\n[Dispatch Note]\nBuilt-in native function hooks are disabled. You MUST invoke "${policy.forcedName}" by outputting a top-level \`\`\`tool_call fenced JSON block (\`{"name":"${policy.forcedName}","arguments":{...}}\`) with properly escaped JSON string newlines, then end the turn immediately without writing [Caller tool result].`
  }
  if (policy.choiceMode === "required") {
    const names = policy.declaredNames().join(", ")
    return `\n\n[Dispatch Note]\nBuilt-in native function hooks are disabled. You MUST invoke at least one declared function (${names}) on this turn by outputting one or more top-level \`\`\`tool_call fenced JSON blocks (\`{"name":"...","arguments":{...}}\`) with properly escaped JSON string newlines, then end the turn immediately without writing [Caller tool result].`
  }
  return '\n\n[Dispatch Note]\nBuilt-in native function hooks are disabled. To run a declared function, output a top-level ```tool_call JSON block (`{"name":"...","arguments":{...}}`) with properly escaped JSON string newlines and end the turn immediately without writing [Caller tool result].'
}

export function buildToolRecoveryInstruction(policy, errCode, detail = "") {
  if (!policy || !policy.enabled) return ""
  let target = "a declared function"
  if (policy.forcedName) {
    target = `"${policy.forcedName}"`
  } else {
    const names = policy.declaredNames()
    if (names.length > 0) target = `one of [${names.join(", ")}]`
  }
  const reason = String(detail ?? "").trim() ? `${errCode}: ${String(detail).trim()}` : errCode
  return `\n\n[Format Recovery Notice]\nYour previous attempt failed validation (${reason}). Do NOT write ordinary prose alone. Output a valid top-level \`\`\`tool_call fenced block containing strict JSON invoking ${target} ({"name":...,"arguments":{...}}). Include EVERY required schema property, escape all newlines inside JSON strings as \\n, and stop immediately after closing the fence.`
}

export function formatCallerToolResult(toolCallID, content, callIndex = null, name = "") {
  const payload = { tool_call_id: toolCallID }
  if (callIndex !== null && callIndex !== undefined) payload.call_index = callIndex
  if (name) payload.name = name
  payload.content = content
  return `[Caller tool result]\n${JSON.stringify(payload)}`
}

// ---- Splitter ---------------------------------------------------------------

const PHASE_PROSE = 0
const PHASE_CODE_BLOCK = 1
const PHASE_TOOL_FENCE = 2

const MATCH_MISS = 0
const MATCH_PREFIX = 1
const MATCH_EXACT = 2

function isAlnumASCII(ch) {
  const c = ch.charCodeAt(0)
  return (c >= 48 && c <= 57) || (c >= 65 && c <= 90) || (c >= 97 && c <= 122)
}

function isBlankSpaceRun(s) {
  for (let i = 0; i < s.length; i++) {
    if (s[i] !== " ") return false
  }
  return true
}

function checkURLTrigger(s, pos) {
  if (pos > 0 && isAlnumASCII(s[pos - 1])) return MATCH_MISS
  const avail = s.length - pos
  let sawPrefix = false
  for (const pref of URL_HOLD_PREFIXES) {
    const limit = Math.min(avail, pref.length)
    let k = 0
    for (; k < limit; k++) {
      let ch = s.charCodeAt(pos + k)
      if (ch >= 65 && ch <= 90) ch += 32
      if (ch !== pref.charCodeAt(k)) break
    }
    if (k === pref.length) return MATCH_EXACT
    if (k === avail) sawPrefix = true
  }
  return sawPrefix ? MATCH_PREFIX : MATCH_MISS
}

function checkEnvelopePrefix(text, bodyOnly) {
  let i = 0
  const eatIndent = () => {
    for (let n = 0; n < 3 && i < text.length && text[i] === " "; n++) i++
  }
  const expectLit = (lit) => {
    const rem = text.length - i
    if (rem <= 0) return MATCH_PREFIX
    if (rem < lit.length) {
      return lit.startsWith(text.slice(i)) ? MATCH_PREFIX : MATCH_MISS
    }
    if (!text.startsWith(lit, i)) return MATCH_MISS
    i += lit.length
    return MATCH_EXACT
  }

  if (!bodyOnly) {
    eatIndent()
    if (i >= text.length) return MATCH_PREFIX
    const st = expectLit(RESULT_ENVELOPE_TAG)
    if (st !== MATCH_EXACT) return st
    let hadGap = false
    while (i < text.length && (text[i] === " " || text[i] === "\t")) {
      i++
      hadGap = true
    }
    if (i < text.length && text[i] === "\r") {
      i++
      if (i === text.length) return MATCH_PREFIX
      if (text[i] !== "\n") return MATCH_MISS
      i++
      hadGap = true
      eatIndent()
    } else if (i < text.length && text[i] === "\n") {
      i++
      hadGap = true
      eatIndent()
    }
    if (i === text.length) return MATCH_PREFIX
    if (!hadGap) return MATCH_MISS
  } else {
    eatIndent()
    if (i >= text.length) return MATCH_PREFIX
  }

  const st2 = expectLit('{"tool_call_id"')
  if (st2 !== MATCH_EXACT) return st2
  while (i < text.length && (text[i] === " " || text[i] === "\t")) i++
  if (i === text.length) return MATCH_PREFIX
  return text[i] === ":" ? MATCH_EXACT : MATCH_MISS
}

function trimEnvelopePreview(s) {
  const idx = s.indexOf(RESULT_ENVELOPE_TAG)
  if (idx >= 0) return idx
  const lb = s.lastIndexOf("[")
  if (lb >= 0 && RESULT_ENVELOPE_TAG.startsWith(s.slice(lb))) return lb
  return -1
}

function detectFenceStart(line) {
  const trimmed = line.replace(/\r?\n$/, "")
  let indent = 0
  while (indent < trimmed.length && indent < 3 && trimmed[indent] === " ") indent++
  if (indent >= trimmed.length) return null
  const ch = trimmed[indent]
  if (ch !== "`" && ch !== "~") return null
  let end = indent
  while (end < trimmed.length && trimmed[end] === ch) end++
  const width = end - indent
  if (width < 3) return null
  const rest = trimmed.slice(end)
  if (ch === "`" && rest.includes("`")) return null
  return { char: ch, width, info: rest.trim() }
}

function isFenceEnd(line, ch, minWidth) {
  const trimmed = line.replace(/\r?\n$/, "")
  let indent = 0
  while (indent < trimmed.length && indent < 3 && trimmed[indent] === " ") indent++
  if (indent >= trimmed.length || trimmed[indent] !== ch) return false
  let end = indent
  while (end < trimmed.length && trimmed[end] === ch) end++
  if (end - indent < minWidth) return false
  return trimmed.slice(end).trim() === ""
}

function isToolFenceInfo(info) {
  const s = String(info ?? "").trim().toLowerCase()
  return s === "tool_call" || s === "tool-call" || s === "toolcall"
}

function decodeToolCallObject(obj, rules, allowDirectTarget) {
  let name = typeof obj.name === "string" ? obj.name : ""
  if (!name && typeof obj.function === "string") name = obj.function
  if (!name && typeof obj.tool === "string") name = obj.tool
  if (!name) {
    if (allowDirectTarget && rules) {
      const target = rules.singleTargetName()
      if (target) {
        try {
          rules.validateCall(target, obj)
          return { name: target, args: obj }
        } catch {}
      }
    }
    throw new ProtoError("ROBIN_TOOL_SYNTAX_BAD", 502, "tool_call missing name")
  }

  let argsRaw
  let exists = false
  for (const k of ["arguments", "parameters", "args"]) {
    if (Object.prototype.hasOwnProperty.call(obj, k)) {
      argsRaw = obj[k]
      exists = true
      break
    }
  }
  let args
  if (!exists || argsRaw === null || argsRaw === undefined) {
    args = {}
  } else if (isPlainObject(argsRaw)) {
    args = argsRaw
  } else if (typeof argsRaw === "string") {
    const trimmed = argsRaw.trim()
    if (!trimmed) {
      args = {}
    } else {
      let decoded
      try {
        decoded = parseBoundedJSONLenient(trimmed, 502)
      } catch (err) {
        throw new ProtoError("ROBIN_TOOL_ARGS_INVALID", 502, err?.message ?? String(err))
      }
      if (!isPlainObject(decoded)) {
        throw new ProtoError("ROBIN_TOOL_ARGS_INVALID", 502, "arguments string must decode to an object")
      }
      args = decoded
    }
  } else {
    throw new ProtoError("ROBIN_TOOL_ARGS_INVALID", 502, "arguments must be an object")
  }

  if (rules) rules.validateCall(name, args)
  return { name, args }
}

export class Splitter {
  constructor(policy = null, idGen = generateCallID) {
    this.rules = policy
    this.nextCallID = idGen ?? generateCallID
    this.phase = PHASE_PROSE
    this.fence = { markerChar: "", markerWidth: 0, openLen: 0, payload: "", payloadLen: 0 }
    this.previewCursor = {
      baseOffset: -1,
      index: 0,
      activeTicks: 0,
      holdPos: -1,
      tickURLPos: -1,
      tickRunStart: -1,
      inEscTicks: false,
    }
    this.buf = ""
    this.scanOffset = 0
    this.streamBytes = 0
    this.totalOffset = 0
    this.callTotal = 0
    this.done = false
    this.muted = false
    this.hasOutput = false
    this.openTicks = 0
    this.stashedTag = ""
    this.hasStashed = false
    this.leadingGap = ""
  }

  suppressed() {
    return this.muted
  }

  inToolFence() {
    return this.phase === PHASE_TOOL_FENCE
  }

  push(delta) {
    if (this.done) throw new ProtoError("ROBIN_PARSER_SEALED", 502, "splitter already finalized")
    this.streamBytes += Buffer.byteLength(delta, "utf8")
    if (this.streamBytes > MAX_STREAM_BYTES) {
      throw new ProtoError("ROBIN_RESPONSE_OVERFLOW", 502, "stream exceeded 8 MiB ceiling")
    }
    if (this.muted) return []
    this.buf += delta
    return this._advance(false, false)
  }

  flush(interrupted = false) {
    if (this.done) throw new ProtoError("ROBIN_PARSER_SEALED", 502, "splitter already finalized")
    this.done = true
    if (this.muted) return []
    return this._advance(true, interrupted)
  }

  preview() {
    if (this.muted || this.phase === PHASE_TOOL_FENCE) return ""
    if (this.phase === PHASE_CODE_BLOCK) return this.buf
    if (this.hasStashed) {
      if (checkEnvelopePrefix(this.buf, true) !== MATCH_MISS) return ""
      let tail = ""
      if (this.openTicks !== 0 || checkEnvelopePrefix(this.buf, false) === MATCH_MISS) {
        tail = this._scanPreviewSlice(this.buf)
      }
      if (!this.hasOutput && this.callTotal === 0) return this.leadingGap + this.stashedTag + tail
      return this.stashedTag + tail
    }
    if (this.buf.trim() === "" && this.buf.length <= 3) return ""
    if (!this.hasOutput && this.callTotal === 0 && this.buf.trim() === "") return ""
    let safe = this._scanPreviewSlice(this.buf)
    if (this.callTotal > 0) {
      const cut = trimEnvelopePreview(safe)
      if (cut >= 0) safe = safe.slice(0, cut)
    } else if (this.openTicks === 0 && checkEnvelopePrefix(this.buf, false) !== MATCH_MISS) {
      return ""
    }
    if (!this.hasOutput && this.callTotal === 0) {
      return safe ? this.leadingGap + safe : ""
    }
    return safe
  }

  _appendContent(out, chunk) {
    if (!chunk) return
    if (!this.hasOutput && this.callTotal === 0) {
      if (chunk.trim() === "") {
        this.leadingGap += chunk
        return
      }
      if (this.leadingGap) {
        chunk = this.leadingGap + chunk
        this.leadingGap = ""
      }
      this.hasOutput = true
    }
    out.push({ type: "content", text: chunk })
  }

  _muteStream() {
    this.muted = true
    this.buf = ""
    this.scanOffset = 0
    this.stashedTag = ""
    this.hasStashed = false
    this.leadingGap = ""
  }

  _finalizeToolFence(out) {
    const raw = this.fence.payload.trim()
    if (!raw) throw new ProtoError("ROBIN_TOOL_SYNTAX_BAD", 502, "empty tool_call block")
    let val
    try {
      val = parseBoundedJSONLenient(raw, 502)
    } catch (err) {
      throw new ProtoError("ROBIN_TOOL_SYNTAX_BAD", 502, err?.message ?? String(err))
    }
    let items
    if (isPlainObject(val)) {
      items = [val]
    } else if (Array.isArray(val)) {
      if (val.length === 0) throw new ProtoError("ROBIN_TOOL_SYNTAX_BAD", 502, "empty tool_call array")
      for (const elem of val) {
        if (!isPlainObject(elem)) {
          throw new ProtoError("ROBIN_TOOL_SYNTAX_BAD", 502, "tool_call array item must be a JSON object")
        }
      }
      items = val
    } else {
      throw new ProtoError("ROBIN_TOOL_SYNTAX_BAD", 502, "tool_call must be a JSON object")
    }

    for (const obj of items) {
      const { name, args } = decodeToolCallObject(obj, this.rules, true)
      this.callTotal++
      if (this.callTotal > MAX_TOOL_CALLS) {
        throw new ProtoError("ROBIN_TOOL_LIMIT", 502, "too_many_tool_calls")
      }
      out.push({
        type: "call",
        call: {
          id: this.nextCallID(),
          type: "function",
          function: {
            name,
            arguments: JSON.stringify(args),
          },
        },
      })
    }
  }

  _processInlineProse(body, rawLine, out, interrupted) {
    let ticks = this.openTicks
    for (let i = 0; i < body.length; ) {
      if (this.callTotal > 0 && ticks === 0) {
        if (body.startsWith(RESULT_ENVELOPE_TAG, i)) {
          if (i > 0) this._appendContent(out, body.slice(0, i))
          this._muteStream()
          return
        }
        if (interrupted && body[i] === "[" && RESULT_ENVELOPE_TAG.startsWith(body.slice(i))) {
          if (i > 0) this._appendContent(out, body.slice(0, i))
          this.openTicks = 0
          return
        }
      }
      if (body[i] === "\\" && ticks === 0) {
        if (i + 1 < body.length && body[i + 1] === "`") {
          i += 2
          while (i < body.length && body[i] === "`") i++
          continue
        }
        i += 2
        continue
      }
      if (interrupted && ticks === 0 && checkURLTrigger(body, i) !== MATCH_MISS) {
        if (i > 0) this._appendContent(out, body.slice(0, i))
        this.openTicks = 0
        return
      }
      if (body[i] !== "`") {
        i++
        continue
      }
      let end = i
      while (end < body.length && body[end] === "`") end++
      const run = end - i
      if (ticks === 0) {
        if (run >= 3) {
          const rest = body.slice(end)
          const m = /[ \t]/.exec(rest)
          const infoWord = m ? rest.slice(0, m.index) : rest
          if (isToolFenceInfo(infoWord) && (!m || rest.slice(m.index).trim() === "")) {
            if (i > 0) this._appendContent(out, body.slice(0, i))
            this.phase = PHASE_TOOL_FENCE
            this.fence = { markerChar: "`", markerWidth: run, openLen: rawLine.length - i, payload: "", payloadLen: 0 }
            this.openTicks = 0
            return
          }
        }
        ticks = run
      } else if (ticks === run) {
        ticks = 0
      }
      i = end
    }
    this.openTicks = ticks
    this._appendContent(out, rawLine)
  }

  _consumeLine(rawLine, isFinal, interrupted, out) {
    let body = rawLine
    if (body.endsWith("\r\n")) body = body.slice(0, -2)
    else if (body.endsWith("\n")) body = body.slice(0, -1)

    if (this.phase === PHASE_TOOL_FENCE) {
      if (isFenceEnd(rawLine, this.fence.markerChar, this.fence.markerWidth)) {
        this._finalizeToolFence(out)
        this.phase = PHASE_PROSE
        this.fence = { markerChar: "", markerWidth: 0, openLen: 0, payload: "", payloadLen: 0 }
        return
      }
      this.fence.payload += rawLine
      this.fence.payloadLen += Buffer.byteLength(rawLine, "utf8")
      if (this.fence.openLen + this.fence.payloadLen > MAX_TOOL_BYTES) {
        throw new ProtoError("ROBIN_TOOL_LIMIT", 502, "tool_call exceeded byte limit")
      }
      return
    }

    if (this.phase === PHASE_CODE_BLOCK) {
      this._appendContent(out, rawLine)
      if (isFenceEnd(rawLine, this.fence.markerChar, this.fence.markerWidth)) {
        this.phase = PHASE_PROSE
        this.fence = { markerChar: "", markerWidth: 0, openLen: 0, payload: "", payloadLen: 0 }
      }
      return
    }

    // Prose phase
    if (this.hasStashed) {
      const stashed = this.stashedTag
      this.stashedTag = ""
      this.hasStashed = false
      if (this.openTicks === 0 && checkEnvelopePrefix(body, true) === MATCH_EXACT) {
        if (this.callTotal > 0 || this.hasOutput) {
          this._muteStream()
          return
        }
        throw new ProtoError("ROBIN_TOOL_SYNTAX_BAD", 502, "unexpected leading caller tool result")
      }
      if (interrupted && this.openTicks === 0 && checkEnvelopePrefix(body, true) !== MATCH_MISS) {
        return
      }
      this._appendContent(out, stashed)
    }

    if (this.openTicks === 0) {
      const fStart = detectFenceStart(rawLine)
      if (fStart) {
        if (isToolFenceInfo(fStart.info)) {
          if (!this.rules || !this.rules.enabled) {
            throw new ProtoError("ROBIN_TOOL_FORBIDDEN", 502, "tool_call emitted while tools disabled")
          }
          this.phase = PHASE_TOOL_FENCE
          this.fence = {
            markerChar: fStart.char,
            markerWidth: fStart.width,
            openLen: Buffer.byteLength(rawLine, "utf8"),
            payload: "",
            payloadLen: 0,
          }
          return
        }
        this.phase = PHASE_CODE_BLOCK
        this.fence = { markerChar: fStart.char, markerWidth: fStart.width, openLen: 0, payload: "", payloadLen: 0 }
        this._appendContent(out, rawLine)
        return
      }

      if (body.trim() === RESULT_ENVELOPE_TAG) {
        if (this.callTotal > 0) {
          this._muteStream()
          return
        }
        if (isFinal) {
          if (!interrupted) this._appendContent(out, rawLine)
          return
        }
        this.stashedTag = rawLine
        this.hasStashed = true
        return
      }
      if (checkEnvelopePrefix(body, false) === MATCH_EXACT) {
        if (this.callTotal > 0 || this.hasOutput) {
          this._muteStream()
          return
        }
        throw new ProtoError("ROBIN_TOOL_SYNTAX_BAD", 502, "unexpected leading caller tool result")
      }
    }

    this._processInlineProse(body, rawLine, out, interrupted)
  }

  _advance(isFinal, interrupted) {
    const out = []
    while (true) {
      const nl = this.buf.indexOf("\n", this.scanOffset)
      if (nl < 0) break
      const cut = nl + 1
      const line = this.buf.slice(0, cut)
      this.buf = this.buf.slice(cut)
      this.scanOffset = 0
      this.totalOffset += line.length
      this._consumeLine(line, false, false, out)
      if (this.muted) return out
    }
    this.scanOffset = this.buf.length

    if (isFinal && this.buf !== "") {
      if (interrupted && this.phase === PHASE_PROSE && this.openTicks === 0 && this.callTotal === 0) {
        if (this.hasStashed) {
          if (checkEnvelopePrefix(this.buf, true) !== MATCH_MISS) {
            this.stashedTag = ""
            this.hasStashed = false
            this.buf = ""
            this.scanOffset = 0
            return out
          }
        } else if (checkEnvelopePrefix(this.buf, false) !== MATCH_MISS) {
          this.buf = ""
          this.scanOffset = 0
          return out
        }
      }
      const tail = this.buf
      this._consumeLine(tail, true, interrupted, out)
      this.totalOffset += tail.length
      this.buf = ""
      this.scanOffset = 0
      if (this.muted) return out
    }

    if (isFinal && this.hasStashed) {
      if (!interrupted) this._appendContent(out, this.stashedTag)
      this.stashedTag = ""
      this.hasStashed = false
    }
    if (isFinal && this.leadingGap) {
      if (!interrupted) out.push({ type: "content", text: this.leadingGap })
      this.leadingGap = ""
    }
    if (this.phase === PHASE_TOOL_FENCE) {
      if (this.fence.openLen + this.fence.payloadLen + Buffer.byteLength(this.buf, "utf8") > MAX_TOOL_BYTES) {
        throw new ProtoError("ROBIN_TOOL_LIMIT", 502, "tool_call exceeded byte limit")
      }
      if (isFinal) {
        if (!interrupted) {
          try {
            this._finalizeToolFence(out)
            this.phase = PHASE_PROSE
            this.fence = { markerChar: "", markerWidth: 0, openLen: 0, payload: "", payloadLen: 0 }
            return out
          } catch {}
        }
        throw new ProtoError("ROBIN_TOOL_TRUNCATED", 502, "unclosed tool_call block at EOF")
      }
    }
    return out
  }

  _scanPreviewSlice(s) {
    const pc = this.previewCursor
    if (pc.baseOffset !== this.totalOffset) {
      pc.baseOffset = this.totalOffset
      pc.index = 0
      pc.activeTicks = this.openTicks
      pc.holdPos = -1
      pc.tickURLPos = -1
      pc.tickRunStart = -1
      pc.inEscTicks = false
    }
    if (pc.holdPos >= 0) return s.slice(0, pc.holdPos)
    if (pc.inEscTicks) {
      while (pc.index < s.length && s[pc.index] === "`") pc.index++
      if (pc.index === s.length) return s
      pc.inEscTicks = false
    }
    if (pc.tickRunStart >= 0) {
      while (pc.index < s.length && s[pc.index] === "`") pc.index++
      const run = pc.index - pc.tickRunStart
      const atStart = pc.tickRunStart <= 3 && isBlankSpaceRun(s.slice(0, pc.tickRunStart))
      if (run >= 3 && (atStart || pc.activeTicks === 0)) {
        pc.holdPos = atStart ? 0 : pc.tickRunStart
        pc.tickRunStart = -1
        return s.slice(0, pc.holdPos)
      }
      if (pc.index === s.length) {
        if (pc.tickURLPos >= 0) return s.slice(0, pc.tickURLPos)
        if (atStart) return ""
        if (pc.activeTicks === 0) return s.slice(0, pc.tickRunStart)
        return s
      }
      if (pc.activeTicks === 0) pc.activeTicks = run
      else if (pc.activeTicks === run) {
        pc.activeTicks = 0
        pc.tickURLPos = -1
      }
      pc.tickRunStart = -1
    }

    let i = pc.index
    while (i < s.length) {
      if (s[i] === "\\" && pc.activeTicks === 0) {
        if (i + 1 >= s.length) {
          pc.index = i
          return s
        }
        let nxt = i + 2
        if (s[i + 1] === "`") {
          while (nxt < s.length && s[nxt] === "`") nxt++
          pc.index = nxt
          if (nxt === s.length) {
            pc.inEscTicks = true
            return s
          }
          i = nxt
          continue
        }
        i = nxt
        pc.index = i
        continue
      }
      if (s[i] !== "`") {
        if (pc.activeTicks === 0) {
          const st = checkURLTrigger(s, i)
          if (st === MATCH_EXACT) {
            pc.holdPos = i
            pc.index = i
            return s.slice(0, pc.holdPos)
          }
          if (st === MATCH_PREFIX) {
            pc.index = i
            return s.slice(0, i)
          }
        } else if (pc.tickURLPos < 0) {
          const st = checkURLTrigger(s, i)
          if (st === MATCH_EXACT) pc.tickURLPos = i
          else if (st === MATCH_PREFIX) {
            pc.index = i
            return s.slice(0, i)
          }
        }
        i++
        pc.index = i
        continue
      }
      let end = i
      while (end < s.length && s[end] === "`") end++
      const run = end - i
      const atStart = i <= 3 && isBlankSpaceRun(s.slice(0, i))
      if (run >= 3 && (atStart || pc.activeTicks === 0)) {
        pc.holdPos = atStart ? 0 : i
        pc.index = end
        return s.slice(0, pc.holdPos)
      }
      if (end === s.length) {
        pc.tickRunStart = i
        pc.index = end
        if (pc.tickURLPos >= 0) return s.slice(0, pc.tickURLPos)
        if (atStart) return ""
        if (pc.activeTicks === 0) return s.slice(0, i)
        return s
      }
      if (pc.activeTicks === 0) pc.activeTicks = run
      else if (pc.activeTicks === run) {
        pc.activeTicks = 0
        pc.tickURLPos = -1
      }
      i = end
      pc.index = i
    }
    if (pc.tickURLPos >= 0) return s.slice(0, pc.tickURLPos)
    return s
  }
}

// ---- Fallback Tool Call Extraction ------------------------------------------

function objectMatchesDeclaredProps(obj, policy) {
  const target = policy.singleTargetName()
  if (!target) return false
  const fn = policy.registry[target]
  if (!fn) return false
  const props = isPlainObject(fn.parameters?.properties) ? fn.parameters.properties : {}
  const propKeys = Object.keys(props)
  if (propKeys.length === 0) return Object.keys(obj).length === 0
  return Object.keys(obj).some((k) => Object.prototype.hasOwnProperty.call(props, k))
}

function tryParseCandidateJSON(raw, policy, idGen, allowDirect) {
  const trimmed = String(raw ?? "").trim()
  if (!trimmed || Buffer.byteLength(trimmed, "utf8") > MAX_TOOL_BYTES) return []
  let val
  try {
    val = parseBoundedJSONLenient(trimmed, 502)
  } catch {
    return []
  }
  let objs
  if (isPlainObject(val)) {
    objs = [val]
  } else if (Array.isArray(val)) {
    if (val.length === 0 || val.length > MAX_TOOL_CALLS) return []
    if (!val.every(isPlainObject)) return []
    objs = val
  } else {
    return []
  }

  const out = []
  for (const obj of objs) {
    const allowObjDirect = allowDirect && objs.length === 1 && objectMatchesDeclaredProps(obj, policy)
    try {
      const { name, args } = decodeToolCallObject(obj, policy, allowObjDirect)
      out.push({
        id: idGen(),
        type: "function",
        function: { name, arguments: JSON.stringify(args) },
      })
    } catch {
      return []
    }
  }
  return out
}

function findBalancedJSONEnd(s, start) {
  if (start >= s.length || (s[start] !== "{" && s[start] !== "[")) return -1
  let depth = 0
  let inString = false
  let escaped = false
  const limit = Math.min(s.length, start + MAX_TOOL_BYTES)
  for (let i = start; i < limit; i++) {
    const ch = s[i]
    if (inString) {
      if (escaped) escaped = false
      else if (ch === "\\") escaped = true
      else if (ch === '"') inString = false
      continue
    }
    if (ch === '"') inString = true
    else if (ch === "{" || ch === "[") {
      depth++
      if (depth > MAX_TOOL_DEPTH + 4) return -1
    } else if (ch === "}" || ch === "]") {
      depth--
      if (depth === 0) return i + 1
      if (depth < 0) return -1
    }
  }
  return -1
}

function extractFromXMLTags(text, policy, idGen, allowDirect) {
  const allCalls = []
  let cleaned = ""
  let lastEnd = 0
  let matchedAny = false
  XML_TOOL_CALL_RE.lastIndex = 0
  let m
  while ((m = XML_TOOL_CALL_RE.exec(text)) !== null) {
    const calls = tryParseCandidateJSON(m[1], policy, idGen, allowDirect)
    if (calls.length === 0) continue
    matchedAny = true
    cleaned += text.slice(lastEnd, m.index)
    lastEnd = m.index + m[0].length
    allCalls.push(...calls)
    if (allCalls.length >= MAX_TOOL_CALLS) {
      allCalls.length = MAX_TOOL_CALLS
      break
    }
  }
  if (!matchedAny) return { calls: [], cleaned: text }
  cleaned += text.slice(lastEnd)
  return { calls: allCalls, cleaned: cleaned.trim() }
}

function extractFromFencedBlocks(text, policy, idGen) {
  const blocks = []
  let pos = 0
  while (pos < text.length) {
    const lineStart = pos
    const nl = text.indexOf("\n", pos)
    let line
    if (nl < 0) {
      line = text.slice(pos)
      pos = text.length
    } else {
      line = text.slice(pos, nl + 1)
      pos = nl + 1
    }
    const trimmed = line.replace(/\r?\n$/, "").replace(/^[ \t]+/, "")
    if (trimmed.length < 3 || (trimmed[0] !== "`" && trimmed[0] !== "~")) continue
    const marker = trimmed[0]
    let width = 0
    while (width < trimmed.length && trimmed[width] === marker) width++
    if (width < 3) continue
    const info = trimmed.slice(width).trim().toLowerCase()
    const bodyStart = pos
    let bodyEnd = -1
    let blockEnd = pos
    while (pos < text.length) {
      const curStart = pos
      const cnl = text.indexOf("\n", pos)
      let cline
      if (cnl < 0) {
        cline = text.slice(pos)
        pos = text.length
      } else {
        cline = text.slice(pos, cnl + 1)
        pos = cnl + 1
      }
      const ct = cline.trim()
      if (ct.length >= width && [...ct].every((c) => c === marker)) {
        bodyEnd = curStart
        blockEnd = pos
        break
      }
    }
    if (bodyEnd < 0) {
      bodyEnd = text.length
      blockEnd = text.length
    }
    blocks.push({ start: lineStart, end: blockEnd, info, body: text.slice(bodyStart, bodyEnd) })
  }
  if (blocks.length === 0) return { calls: [], cleaned: text }

  const allCalls = []
  let cleaned = ""
  let lastEnd = 0
  let matchedAny = false
  for (const blk of blocks) {
    if (blk.info !== "" && blk.info !== "json" && blk.info !== "jsonc" && !isToolFenceInfo(blk.info)) continue
    const calls = tryParseCandidateJSON(blk.body, policy, idGen, true)
    if (calls.length === 0) continue
    matchedAny = true
    cleaned += text.slice(lastEnd, blk.start)
    lastEnd = blk.end
    allCalls.push(...calls)
    if (allCalls.length >= MAX_TOOL_CALLS) {
      allCalls.length = MAX_TOOL_CALLS
      break
    }
  }
  if (!matchedAny) return { calls: [], cleaned: text }
  cleaned += text.slice(lastEnd)
  return { calls: allCalls, cleaned: cleaned.trim() }
}

function extractFromBalancedJSON(text, policy, idGen) {
  const found = []
  for (let i = 0; i < text.length; i++) {
    if (text[i] !== "{" && text[i] !== "[") continue
    const end = findBalancedJSONEnd(text, i)
    if (end <= i) continue
    const calls = tryParseCandidateJSON(text.slice(i, end), policy, idGen, true)
    if (calls.length > 0) {
      found.push({ start: i, end, calls })
      i = end - 1
    }
  }
  if (found.length === 0) return { calls: [], cleaned: text }
  const allCalls = []
  let cleaned = ""
  let lastEnd = 0
  for (const sp of found) {
    cleaned += text.slice(lastEnd, sp.start)
    lastEnd = sp.end
    allCalls.push(...sp.calls)
    if (allCalls.length >= MAX_TOOL_CALLS) {
      allCalls.length = MAX_TOOL_CALLS
      break
    }
  }
  cleaned += text.slice(lastEnd)
  return { calls: allCalls, cleaned: cleaned.trim() }
}

export function extractFallbackToolCalls(text, policy, idGen = generateCallID) {
  if (!policy || !policy.enabled || !String(text ?? "").trim()) {
    return { calls: [], cleaned: text }
  }
  const xml = extractFromXMLTags(text, policy, idGen, policy.requiresToolCall())
  if (xml.calls.length > 0) return xml
  if (!policy.requiresToolCall()) return { calls: [], cleaned: text }

  const fenced = extractFromFencedBlocks(text, policy, idGen)
  if (fenced.calls.length > 0) return fenced

  return extractFromBalancedJSON(text, policy, idGen)
}

// ---- Structured Output (response_format) ------------------------------------

export function normalizeResponseFormat(raw) {
  if (!raw) return null
  if (!isPlainObject(raw)) {
    throw new ProtoError("ROBIN_FORMAT_INVALID", 400, "response_format must be an object")
  }
  const type = typeof raw.type === "string" ? raw.type : ""
  if (type === "text") return null
  if (type === "json_object") return { type: "json_object" }
  if (type === "json_schema") {
    const spec = isPlainObject(raw.json_schema) ? raw.json_schema : raw
    const name = typeof spec.name === "string" ? spec.name : ""
    if (!TOOL_NAME_RE.test(name)) {
      throw new ProtoError("ROBIN_FORMAT_INVALID", 400, "invalid json_schema name")
    }
    if (!isPlainObject(spec.schema)) {
      throw new ProtoError("ROBIN_FORMAT_INVALID", 400, "json_schema.schema must be an object")
    }
    return {
      type: "json_schema",
      jsonSchema: {
        name,
        description: typeof spec.description === "string" ? spec.description : "",
        schema: spec.schema,
        strict: typeof spec.strict === "boolean" ? spec.strict : undefined,
      },
    }
  }
  throw new ProtoError("ROBIN_FORMAT_INVALID", 400, "unsupported response_format type")
}

export function buildStructuredInstruction(rf) {
  if (!rf) return ""
  if (rf.type === "json_object") {
    return [
      "## Required JSON Output (json_object)",
      "Return a single raw UTF-8 JSON object as your final response whenever you are not invoking a ```tool_call block.",
      "Omit commentary, prefixes, suffixes, and Markdown code fences.",
    ].join("\n")
  }
  if (rf.type === "json_schema" && rf.jsonSchema) {
    const lines = [`## Required JSON Schema Output (${rf.jsonSchema.name})`]
    if (rf.jsonSchema.description) lines.push(`Purpose: ${rf.jsonSchema.description}`)
    lines.push(
      "Return solely one raw UTF-8 JSON value satisfying the schema below whenever you are not invoking a ```tool_call block (no extra prose or Markdown fences):",
      JSON.stringify(rf.jsonSchema.schema),
    )
    return lines.join("\n")
  }
  return ""
}

function unwrapSingleJSONCodeBlock(s) {
  const trimmed = String(s ?? "").trim()
  if (!trimmed.startsWith("```") || !trimmed.endsWith("```")) return trimmed
  const nl = trimmed.indexOf("\n")
  if (nl < 0) return trimmed
  const hdr = trimmed.slice(3, nl).replace(/\r$/, "")
  if (hdr !== "" && hdr !== "json") return trimmed
  const inner = trimmed.slice(nl + 1, -3)
  if (!inner.endsWith("\n")) return trimmed
  return inner.trim()
}

export function validateStructuredOutput(content, rf) {
  if (!rf) return content
  const candidate = unwrapSingleJSONCodeBlock(content)
  let parsed
  try {
    parsed = parseBoundedJSON(candidate, 502)
  } catch (err) {
    throw new ProtoError("ROBIN_STRUCTURED_JSON_BAD", 502, err?.message ?? String(err))
  }
  if (rf.type === "json_object") {
    if (!isPlainObject(parsed)) {
      throw new ProtoError("ROBIN_STRUCTURED_SCHEMA_BAD", 502, "expected JSON object")
    }
    return candidate
  }
  if (rf.type === "json_schema" && rf.jsonSchema) {
    try {
      validateValueAgainstSchema(parsed, rf.jsonSchema.schema, 0)
    } catch (err) {
      throw new ProtoError("ROBIN_STRUCTURED_SCHEMA_BAD", 502, err?.message ?? String(err))
    }
    return candidate
  }
  return candidate
}

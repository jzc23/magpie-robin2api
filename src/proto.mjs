// Pure-JS protobuf wire encoder/decoder ported from Robin2API (internal/wire/proto.go).
// Preserves unknown fields and legacy groups faithfully within strict safety budgets.

export const MAX_MESSAGE_BYTES = 16 * 1024 * 1024
const MAX_FIELDS = 100_000
const MAX_GROUP_DEPTH = 32
const MAX_FIELD_NUM = 0x1fffffff

export const WIRE_VARINT = 0
export const WIRE_FIXED64 = 1
export const WIRE_BYTES = 2
export const WIRE_START_GROUP = 3
export const WIRE_END_GROUP = 4
export const WIRE_FIXED32 = 5

const textEncoder = new TextEncoder()
const utf8FatalDecoder = new TextDecoder("utf-8", { fatal: true })

export function isValidUtf8(bytes) {
  try {
    utf8FatalDecoder.decode(bytes)
    return true
  } catch {
    return false
  }
}

export function decodeUtf8Strict(bytes) {
  return utf8FatalDecoder.decode(bytes)
}

export function encodeVarint(value) {
  let v = typeof value === "bigint" ? value : BigInt(value)
  if (v < 0n) {
    v = BigInt.asUintN(64, v)
  }
  const out = []
  while (v >= 0x80n) {
    out.push(Number((v & 0x7fn) | 0x80n))
    v >>= 7n
  }
  out.push(Number(v))
  return new Uint8Array(out)
}

export function appendVarint(chunks, value) {
  chunks.push(encodeVarint(value))
}

export function decodeVarint(data, offset) {
  let val = 0n
  for (let i = 0; i < 10; i++) {
    if (offset + i >= data.length) {
      throw new Error("wire: truncated varint")
    }
    const b = data[offset + i]
    if (i === 9 && b > 1) {
      throw new Error("wire: varint overflows uint64")
    }
    val |= BigInt(b & 0x7f) << BigInt(7 * i)
    if ((b & 0x80) === 0) {
      return { value: val, next: offset + i + 1 }
    }
  }
  throw new Error("wire: invalid varint")
}

export function concatBytes(...parts) {
  let total = 0
  for (const p of parts) {
    if (p && p.length) total += p.length
  }
  const out = new Uint8Array(total)
  let off = 0
  for (const p of parts) {
    if (!p || !p.length) continue
    out.set(p, off)
    off += p.length
  }
  return out
}

export function fieldVarint(num, val) {
  const tag = (BigInt(num) << 3n) | BigInt(WIRE_VARINT)
  return concatBytes(encodeVarint(tag), encodeVarint(val))
}

export function fieldBytes(num, payload) {
  const buf = payload ? (payload instanceof Uint8Array ? payload : new Uint8Array(payload)) : new Uint8Array(0)
  const tag = (BigInt(num) << 3n) | BigInt(WIRE_BYTES)
  return concatBytes(encodeVarint(tag), encodeVarint(buf.length), buf)
}

export function fieldString(num, s) {
  return fieldBytes(num, textEncoder.encode(String(s ?? "")))
}

export function parseProto(input) {
  const data = input instanceof Uint8Array ? input : new Uint8Array(input ?? 0)
  if (data.length > MAX_MESSAGE_BYTES) {
    throw new Error("wire: message exceeds 16 MiB budget")
  }
  let count = 0

  function parseSeq(start, group, inGroup, depth) {
    if (depth > MAX_GROUP_DEPTH) {
      throw new Error("wire: group nesting depth exceeded")
    }
    const fields = []
    let pos = start
    while (pos < data.length) {
      count++
      if (count > MAX_FIELDS) {
        throw new Error("wire: field count exceeded")
      }
      const begin = pos
      const { value: key, next } = decodeVarint(data, pos)
      pos = next
      const num64 = key >> 3n
      const wt = Number(key & 7n)
      if (num64 < 1n || num64 > BigInt(MAX_FIELD_NUM)) {
        throw new Error(`wire: invalid field number ${num64}`)
      }
      const num = Number(num64)
      if (wt === WIRE_END_GROUP) {
        if (!inGroup || num !== group) {
          throw new Error("wire: unmatched end group")
        }
        return { fields, next: pos, contentEnd: begin }
      }
      let payloadStart = pos
      let payloadEnd = 0
      switch (wt) {
        case WIRE_VARINT: {
          const v = decodeVarint(data, pos)
          pos = v.next
          payloadEnd = pos
          break
        }
        case WIRE_FIXED64:
          pos += 8
          payloadEnd = pos
          break
        case WIRE_FIXED32:
          pos += 4
          payloadEnd = pos
          break
        case WIRE_BYTES: {
          const sz = decodeVarint(data, pos)
          if (sz.value > BigInt(MAX_MESSAGE_BYTES)) {
            throw new Error("wire: length-delimited field exceeds limit")
          }
          payloadStart = sz.next
          pos = payloadStart + Number(sz.value)
          payloadEnd = pos
          break
        }
        case WIRE_START_GROUP: {
          const inner = parseSeq(pos, num, true, depth + 1)
          payloadEnd = inner.contentEnd
          pos = inner.next
          break
        }
        default:
          throw new Error(`wire: unsupported wire type ${wt}`)
      }
      if (pos > data.length) {
        throw new Error("wire: truncated field payload")
      }
      fields.push({
        number: num,
        wire: wt,
        raw: data.subarray(begin, pos),
        payload: data.subarray(payloadStart, payloadEnd),
      })
    }
    if (inGroup) {
      throw new Error("wire: unterminated group")
    }
    return { fields, next: pos, contentEnd: pos }
  }

  return parseSeq(0, 0, false, 0).fields
}

export function findOne(fields, num, wt) {
  let matched = null
  for (const f of fields) {
    if (f.number === num) {
      if (matched !== null) {
        throw new Error(`wire: duplicate singular field ${num}`)
      }
      if (f.wire !== wt) {
        throw new Error(`wire: field ${num} has wire type ${f.wire}, expected ${wt}`)
      }
      matched = f
    }
  }
  return matched
}

export function findAll(fields, num) {
  const out = []
  for (const f of fields) {
    if (f.number === num) out.push(f)
  }
  return out
}

export function scalarUint64(f) {
  if (!f) return 0n
  if (f.wire !== WIRE_VARINT) {
    throw new Error(`wire: field ${f.number} is not varint`)
  }
  const { value, next } = decodeVarint(f.payload, 0)
  if (next !== f.payload.length) {
    throw new Error(`wire: malformed scalar field ${f.number}`)
  }
  return value
}

export function float32Value(f) {
  if (!f || f.wire !== WIRE_FIXED32 || f.payload.length !== 4) {
    throw new Error("wire: invalid fixed32 float")
  }
  const view = new DataView(f.payload.buffer, f.payload.byteOffset, 4)
  const val = view.getFloat32(0, true)
  if (!Number.isFinite(val)) {
    throw new Error("wire: non-finite float32")
  }
  return val
}

export function float64Value(f) {
  if (!f || f.wire !== WIRE_FIXED64 || f.payload.length !== 8) {
    throw new Error("wire: invalid fixed64 double")
  }
  const view = new DataView(f.payload.buffer, f.payload.byteOffset, 8)
  const val = view.getFloat64(0, true)
  if (!Number.isFinite(val)) {
    throw new Error("wire: non-finite float64")
  }
  return val
}

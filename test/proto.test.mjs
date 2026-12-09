import { describe, expect, test } from "bun:test"
import {
  WIRE_BYTES,
  WIRE_FIXED32,
  WIRE_VARINT,
  concatBytes,
  decodeVarint,
  encodeVarint,
  fieldBytes,
  fieldString,
  fieldVarint,
  findOne,
  float32Value,
  parseProto,
  scalarUint64,
} from "../src/proto.mjs"
import { StreamFrameDecoder, frameGRPC } from "../src/grpc.mjs"
import {
  buildDeleteConversationRequest,
  buildTurnWire,
  decodeContinuationFrame,
  decodeGenerateFrame,
} from "../src/robin-wire.mjs"

describe("proto & grpc wire", () => {
  test("varint roundtrip including uint64 boundary", () => {
    for (const v of [0n, 1n, 127n, 128n, 529n, 668n, 1003n, 0xffffffffn, (1n << 53n) + 7n]) {
      const enc = encodeVarint(v)
      const dec = decodeVarint(enc, 0)
      expect(dec.value).toBe(v)
      expect(dec.next).toBe(enc.length)
    }
  })

  test("parseProto decodes varint, string, bytes, and fixed32 float", () => {
    const f32 = new Uint8Array(4)
    new DataView(f32.buffer).setFloat32(0, 0.75, true)
    const tagFixed32 = encodeVarint((2n << 3n) | BigInt(WIRE_FIXED32))
    const payload = concatBytes(fieldVarint(1, 42), tagFixed32, f32, fieldString(3, "hello"))

    const fields = parseProto(payload)
    expect(scalarUint64(findOne(fields, 1, WIRE_VARINT))).toBe(42n)
    expect(float32Value(findOne(fields, 2, WIRE_FIXED32))).toBeCloseTo(0.75, 5)
    expect(new TextDecoder().decode(findOne(fields, 3, WIRE_BYTES).payload)).toBe("hello")
  })

  test("StreamFrameDecoder handles byte-by-byte fragmented frames", () => {
    const f1 = frameGRPC(fieldString(1, "alpha"))
    const f2 = frameGRPC(fieldString(1, "beta"))
    const combined = concatBytes(f1, f2)

    const dec = new StreamFrameDecoder()
    const got = []
    for (let i = 0; i < combined.length; i++) {
      got.push(...dec.feed(combined.subarray(i, i + 1)))
    }
    dec.finish()
    expect(got.length).toBe(2)
    expect(new TextDecoder().decode(findOne(parseProto(got[0]), 1, WIRE_BYTES).payload)).toBe("alpha")
    expect(new TextDecoder().decode(findOne(parseProto(got[1]), 1, WIRE_BYTES).payload)).toBe("beta")
  })

  test("buildTurnWire builds 3 valid gRPC frames", () => {
    const wire = buildTurnWire({
      userText: "hello robin",
      modeCategory: 3,
      thinkingLevel: 2,
      temporaryChat: true,
    })
    const dec = new StreamFrameDecoder()
    const frames = dec.feed(wire)
    dec.finish()
    expect(frames.length).toBe(3)
    const f1 = parseProto(frames[0])
    expect(findOne(f1, 1000, WIRE_BYTES)).not.toBeNull()
    const f2 = parseProto(frames[1])
    expect(findOne(f2, 1007, WIRE_BYTES)).not.toBeNull()
    const f3 = parseProto(frames[2])
    expect(findOne(f3, 1007, WIRE_BYTES)).not.toBeNull()
  })

  test("decodeGenerateFrame and decodeContinuationFrame extract expected fields", () => {
    const modelResp = concatBytes(
      fieldString(1, "resp_1"),
      fieldBytes(2, fieldString(1, "Hello from Robin")),
    )
    const ids = concatBytes(fieldString(1, "conv_abc"), fieldString(2, "req_1"))
    const clientReply = concatBytes(
      fieldBytes(1, modelResp),
      fieldBytes(2, ids),
      fieldVarint(9, 1),
      fieldVarint(41, 3),
      fieldVarint(42, 2),
      fieldString(30, "gemini-neon"),
    )
    const outer = fieldBytes(1003, fieldBytes(1, clientReply))
    const gf = decodeGenerateFrame(outer)
    expect(gf).not.toBeNull()
    expect(gf.responseID).toBe("resp_1")
    expect(gf.text).toBe("Hello from Robin")
    expect(gf.hasText).toBe(true)
    expect(gf.conversationID).toBe("conv_abc")
    expect(gf.completed).toBe(true)
    expect(gf.resolvedModeCategory).toBe(3)
    expect(gf.thinkingLevel).toBe(2)

    const contRaw = concatBytes(fieldString(1, "conv_abc"), fieldBytes(2, new Uint8Array([1, 2, 3, 4])))
    const contOuter = fieldBytes(1014, fieldBytes(1, contRaw))
    const ch = decodeContinuationFrame(contOuter)
    expect(ch).not.toBeNull()
    expect(ch.conversationID).toBe("conv_abc")
    expect(Array.from(ch.sessionContinuationToken)).toEqual([1, 2, 3, 4])

    expect(buildDeleteConversationRequest("conv_abc").length).toBeGreaterThan(2)
  })
})

import { describe, expect, test } from "bun:test"
import {
  WIRE_FIXED32,
  concatBytes,
  encodeVarint,
  fieldBytes,
  fieldString,
  fieldVarint,
  parseProto,
} from "../src/proto.mjs"
import {
  decodePassiveQuota,
  decodeSubscriptionResponse,
  decodeUsageInfo,
  formatMagpieUsage,
} from "../src/rpc.mjs"
import { parseCallbackInput, parseImportedAccounts } from "../src/oauth.mjs"

function fieldFixed32Float(num, val) {
  const b = new Uint8Array(4)
  new DataView(b.buffer).setFloat32(0, val, true)
  return concatBytes(encodeVarint((BigInt(num) << 3n) | BigInt(WIRE_FIXED32)), b)
}

describe("rpc decoders & oauth parsers", () => {
  test("decodeSubscriptionResponse maps native tier codes", () => {
    const payload = concatBytes(fieldVarint(21, 2), fieldVarint(29, 0))
    const info = decodeSubscriptionResponse(payload)
    expect(info.status).toBe("ok")
    expect(info.tier).toBe("pro")
    expect(info.nativeTier).toBe(2)
    expect(info.nativeTierName).toBe("TIER1")
    expect(info.isForced).toBe(false)
  })

  test("decodeUsageInfo and formatMagpieUsage produce Magpie windows", () => {
    const resetSec = Math.floor(Date.now() / 1000) + 3600
    const ts = fieldVarint(1, resetSec)
    const row = concatBytes(fieldBytes(1, ts), fieldFixed32Float(2, 0.425), fieldString(3, "5h Window"))
    const group = concatBytes(fieldVarint(1, 1), fieldBytes(2, row))
    const payload = fieldBytes(3, group)

    const rows = decodeUsageInfo(payload)
    expect(rows.length).toBe(1)
    expect(rows[0].label).toBe("5h Window")
    expect(rows[0].providerPercent).toBe(42.5)
    expect(rows[0].providerTimestamp).toBeTruthy()

    const magpie = formatMagpieUsage({
      subscription: { tier: "pro" },
      quota: { usageRows: rows },
    })
    expect(magpie.plan).toBe("Google AI Pro")
    expect(magpie.signIn).toBe("kept")
    expect(magpie.windows.length).toBe(1)
    expect(magpie.windows[0].name).toBe("5h Window")
    expect(magpie.windows[0].used).toBe(42.5)
    expect(magpie.windows[0].resetSecs).toBeGreaterThan(3500)
  })

  test("decodePassiveQuota parses field 20 budget and formats fallback window", () => {
    const budget = concatBytes(fieldVarint(4, 80), fieldFixed32Float(7, 60), fieldFixed32Float(8, 100))
    const reply = fieldBytes(20, fieldBytes(1, budget))
    const pq = decodePassiveQuota(parseProto(reply))
    expect(pq).not.toBeNull()
    expect(pq.remainingPercent).toBe(60)

    const magpie = formatMagpieUsage({ subscription: { tier: "ultra" }, passiveQuota: pq })
    expect(magpie.plan).toBe("Google AI Ultra")
    expect(magpie.windows[0].used).toBe(40)
  })

  test("parseCallbackInput accepts full URL and bare query strings", () => {
    const q1 = parseCallbackInput("http://127.0.0.1:18765/?code=abc&state=xyz")
    expect(q1.get("code")).toBe("abc")
    expect(q1.get("state")).toBe("xyz")

    const q2 = parseCallbackInput("code=def&state=uvw")
    expect(q2.get("code")).toBe("def")
    expect(q2.get("state")).toBe("uvw")
  })

  test("parseImportedAccounts parses bare refresh tokens and Robin2API JSON", () => {
    expect(parseImportedAccounts("1//0gTEST_TOKEN")[0].refreshToken).toBe("1//0gTEST_TOKEN")
    const jsonList = parseImportedAccounts(
      JSON.stringify({ accounts: [{ email: "u@example.com", refresh_token: "1//0gACC1" }] }),
    )
    expect(jsonList.length).toBe(1)
    expect(jsonList[0].email).toBe("u@example.com")
    expect(jsonList[0].refreshToken).toBe("1//0gACC1")
  })
})

import { describe, expect, test } from "bun:test"
import {
  Splitter,
  compilePolicy,
  extractFallbackToolCalls,
  normalizeResponseFormat,
  parseBoundedJSON,
  parseBoundedJSONLenient,
  validateStructuredOutput,
} from "../src/toolproto.mjs"

const weatherTools = [
  {
    type: "function",
    function: {
      name: "get_weather",
      description: "Get city weather",
      parameters: {
        type: "object",
        required: ["city"],
        properties: { city: { type: "string" }, unit: { type: "string", enum: ["c", "f"] } },
        additionalProperties: false,
      },
    },
  },
]

describe("toolproto", () => {
  test("parseBoundedJSON rejects duplicate keys and parseBoundedJSONLenient repairs raw newlines & trailing commas", () => {
    expect(() => parseBoundedJSON('{"a":1,"a":2}')).toThrow("ROBIN_JSON_DUP_KEY")
    const repaired = parseBoundedJSONLenient('{"text":"line1\nline2",}')
    expect(repaired).toEqual({ text: "line1\nline2" })
  })

  test("Splitter separates prose, extracts tool_call, and suppresses hallucinated caller result", () => {
    const policy = compilePolicy(weatherTools, "auto")
    const sp = new Splitter(policy, () => "call_fixed1")
    const input = [
      "Let me check.\n",
      "```tool_call\n",
      '{"name":"get_weather","arguments":{"city":"Tokyo","unit":"c"}}\n',
      "```\n",
      "[Caller tool result]\n",
      '{"tool_call_id":"call_fixed1","content":"25C"}\n',
      "Fake summary\n",
    ].join("")

    const evs = [...sp.push(input), ...sp.flush(false)]
    const texts = evs.filter((e) => e.type === "content").map((e) => e.text).join("")
    const calls = evs.filter((e) => e.type === "call").map((e) => e.call)

    expect(texts).toBe("Let me check.\n")
    expect(calls.length).toBe(1)
    expect(calls[0].function.name).toBe("get_weather")
    expect(JSON.parse(calls[0].function.arguments)).toEqual({ city: "Tokyo", unit: "c" })
    expect(sp.suppressed()).toBe(true)
  })

  test("extractFallbackToolCalls handles XML <tool_call> and direct required JSON", () => {
    const policyAuto = compilePolicy(weatherTools, "auto")
    const r1 = extractFallbackToolCalls(
      'Sure <tool_call>{"name":"get_weather","arguments":{"city":"Osaka"}}</tool_call>',
      policyAuto,
      () => "call_xml1",
    )
    expect(r1.calls.length).toBe(1)
    expect(r1.cleaned).toBe("Sure")

    const policyReq = compilePolicy(weatherTools, "required")
    const r2 = extractFallbackToolCalls('```json\n{"city":"Kyoto"}\n```', policyReq, () => "call_req1")
    expect(r2.calls.length).toBe(1)
    expect(r2.calls[0].function.name).toBe("get_weather")
    expect(JSON.parse(r2.calls[0].function.arguments)).toEqual({ city: "Kyoto" })
  })

  test("structured output validates json_schema and unwraps ```json fence", () => {
    const rf = normalizeResponseFormat({
      type: "json_schema",
      json_schema: {
        name: "answer",
        schema: {
          type: "object",
          required: ["ok"],
          properties: { ok: { type: "boolean" } },
        },
      },
    })
    const out = validateStructuredOutput('```json\n{"ok":true}\n```', rf)
    expect(JSON.parse(out)).toEqual({ ok: true })
    expect(() => validateStructuredOutput('{"ok":"yes"}', rf)).toThrow("ROBIN_STRUCTURED_SCHEMA_BAD")
  })
})

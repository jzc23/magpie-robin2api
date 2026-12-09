import { describe, expect, test } from "bun:test"
import { PrefixCache, buildContinuationPlan, normalizeToolCallID } from "../src/prefix-cache.mjs"

describe("prefix cache", () => {
  test("normalizeToolCallID normalizes 24-hex call ids", () => {
    expect(normalizeToolCallID("call0123456789abcdef01234567")).toBe("call_0123456789abcdef01234567")
    expect(normalizeToolCallID("call_abc")).toBe("call_abc")
  })

  test("seeds turn 1 and hits on turn 2 with delta prompt", () => {
    const cache = new PrefixCache()
    const owner = "acct1:sess1"
    const acc = "acct1"

    // Turn 1
    const msgs1 = [{ role: "user", content: "Hi" }]
    const plan1 = buildContinuationPlan({
      model: "gemini-neon",
      thinkingLevel: 2,
      messages: msgs1,
      fullPromptLen: 200,
    })
    expect(plan1.eligible).toBe(true)
    expect(plan1.canHit).toBe(false)
    expect(plan1.canSeed).toBe(true)

    const guard1 = cache.captureGuard(owner, acc)
    const nextHash1 = plan1.computeNextPrefixHash({ role: "assistant", content: "Hello!" })
    const saved = cache.saveTurnCursor(owner, "chat", acc, nextHash1, "conv_1", new Uint8Array([1, 2, 3]), guard1)
    expect(saved).toBe(true)

    // Turn 2
    const msgs2 = [
      { role: "user", content: "Hi" },
      { role: "assistant", content: "Hello!" },
      { role: "user", content: "Next question" },
    ]
    const plan2 = buildContinuationPlan({
      model: "gemini-neon",
      thinkingLevel: 2,
      messages: msgs2,
      fullPromptLen: 400,
    })
    expect(plan2.canHit).toBe(true)
    expect(plan2.prefixHash).toBe(nextHash1)
    expect(plan2.deltaPrompt).toContain("Next question")
    expect(plan2.deltaPrompt).not.toContain("Hello!")

    const lease = cache.acquireLease(owner, "chat", plan2.prefixHash, acc)
    expect(lease).not.toBeNull()
    expect(lease.convID).toBe("conv_1")
    // Concurrent fork misses while leased
    expect(cache.acquireLease(owner, "chat", plan2.prefixHash, acc)).toBeNull()

    const nextHash2 = plan2.computeNextPrefixHash({ role: "assistant", content: "Answer 2" })
    expect(lease.commit(nextHash2, "conv_1", new Uint8Array([4, 5, 6]), 300)).toBe(true)
    expect(cache.snapshot().hits).toBe(1)
    expect(cache.snapshot().savedWireBytes).toBe(300)
  })
})

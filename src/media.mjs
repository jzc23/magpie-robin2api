// Multimodal image validation, SSRF-guarded remote download, LRU BlobCache,
// and Google resumable storage uploader (push.clients6.google.com).
// Ported from Robin2API (internal/media/image.go & upload.go).

import { createHash } from "node:crypto"
import { lookup } from "node:dns/promises"
import net from "node:net"
import { USER_AGENT } from "./robin-wire.mjs"

export const DEFAULT_MAX_IMAGES = 24
export const MAX_IMAGES_HARD_LIMIT = 256
export const MAX_SINGLE_IMAGE_BYTES = 20 * 1024 * 1024
export const MAX_TOTAL_IMAGE_BYTES = 64 * 1024 * 1024

export const DEFAULT_UPLOAD_ORIGIN = "https://push.clients6.google.com"
const UPLOAD_PUSH_ID = "feeds/mcudyrk2a4khkz"
const UPLOAD_TENANT_ID = "bard-storage"

export function detectMimeType(buf) {
  if (!buf || buf.length < 3) return null
  if (
    buf.length >= 8 &&
    buf[0] === 0x89 &&
    buf[1] === 0x50 &&
    buf[2] === 0x4e &&
    buf[3] === 0x47 &&
    buf[4] === 0x0d &&
    buf[5] === 0x0a &&
    buf[6] === 0x1a &&
    buf[7] === 0x0a
  ) {
    return "image/png"
  }
  if (buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) {
    return "image/jpeg"
  }
  if (
    buf.length >= 12 &&
    buf[0] === 0x52 &&
    buf[1] === 0x49 &&
    buf[2] === 0x46 &&
    buf[3] === 0x46 &&
    buf[8] === 0x57 &&
    buf[9] === 0x45 &&
    buf[10] === 0x42 &&
    buf[11] === 0x50
  ) {
    return "image/webp"
  }
  return null
}

export function parseImageReference(raw) {
  const s = String(raw ?? "").trim()
  if (!s) throw new Error("media: empty image url")

  if (s.toLowerCase().startsWith("data:")) {
    const comma = s.indexOf(",")
    if (comma < 0) throw new Error("media: malformed data URI")
    const meta = s.slice(5, comma).toLowerCase()
    if (!meta.endsWith(";base64")) throw new Error("media: data URI must be base64 encoded")
    const declaredMime = meta.slice(0, -";base64".length)
    if (!["image/png", "image/jpeg", "image/webp"].includes(declaredMime)) {
      throw new Error(`media: unsupported image mime "${declaredMime}"`)
    }
    const b64 = s.slice(comma + 1).trim()
    if (!b64 || b64.length > Math.floor((MAX_SINGLE_IMAGE_BYTES * 4) / 3) + 16) {
      throw new Error("media: base64 image exceeds size limit")
    }
    const decoded = Buffer.from(b64, "base64")
    if (decoded.length === 0 || decoded.length > MAX_SINGLE_IMAGE_BYTES) {
      throw new Error("media: decoded image exceeds limit")
    }
    const actualMime = detectMimeType(decoded)
    if (!actualMime || actualMime !== declaredMime) {
      throw new Error("media: image header does not match declared mime type")
    }
    return { data: new Uint8Array(decoded), mimeType: actualMime, remoteURL: "" }
  }

  let u
  try {
    u = new URL(s)
  } catch {
    throw new Error("media: invalid remote image URL")
  }
  if ((u.protocol !== "https:" && u.protocol !== "http:") || !u.hostname || u.username || u.password) {
    throw new Error("media: invalid remote image URL")
  }
  return { data: null, mimeType: "", remoteURL: u.toString() }
}

export function isPublicIP(ip) {
  const s = String(ip ?? "").trim().toLowerCase()
  const v = net.isIP(s)
  if (v === 4) {
    const p = s.split(".").map(Number)
    if (p[0] === 0 || p[0] === 10 || p[0] === 127 || p[0] >= 224) return false
    if (p[0] === 169 && p[1] === 254) return false
    if (p[0] === 172 && p[1] >= 16 && p[1] <= 31) return false
    if (p[0] === 192 && p[1] === 168) return false
    if (p[0] === 100 && p[1] >= 64 && p[1] <= 127) return false
    return true
  }
  if (v === 6) {
    if (s === "::" || s === "::1") return false
    if (s.startsWith("::ffff:")) return isPublicIP(s.slice(7))
    if (s.startsWith("fc") || s.startsWith("fd") || s.startsWith("fe8") || s.startsWith("fe9") || s.startsWith("fea") || s.startsWith("feb") || s.startsWith("ff")) {
      return false
    }
    return true
  }
  return false
}

async function assertPublicHost(hostname, lookupImpl = lookup) {
  if (net.isIP(hostname)) {
    if (!isPublicIP(hostname)) throw new Error("media: blocked non-public image address")
    return
  }
  let records
  try {
    records = await lookupImpl(hostname, { all: true })
  } catch {
    throw new Error("media: DNS lookup failed for image host")
  }
  if (!Array.isArray(records) || records.length === 0) {
    throw new Error("media: DNS lookup failed for image host")
  }
  for (const r of records) {
    if (!isPublicIP(r.address)) {
      throw new Error("media: blocked non-public image address")
    }
  }
}

export async function downloadRemoteImages(inputs, { timeoutMs = 30_000, fetchImpl = globalThis.fetch, lookupImpl = lookup, signal } = {}) {
  if (!inputs || inputs.length === 0) return
  let usedBytes = 0
  for (const img of inputs) {
    if (img.data) usedBytes += img.data.length
  }
  if (usedBytes > MAX_TOTAL_IMAGE_BYTES) {
    throw new Error("media: total images exceed 64 MiB limit")
  }

  const deadline = AbortSignal.timeout(Math.min(Math.max(timeoutMs, 1000), 180_000))
  const sig = signal ? AbortSignal.any([signal, deadline]) : deadline

  for (const img of inputs) {
    if (!img.remoteURL) continue
    let currentURL = img.remoteURL
    let resp
    for (let redirects = 0; redirects < 4; redirects++) {
      const u = new URL(currentURL)
      if (u.username || u.password) throw new Error("media: redirect contains userinfo")
      await assertPublicHost(u.hostname, lookupImpl)
      resp = await fetchImpl(currentURL, {
        method: "GET",
        redirect: "manual",
        headers: {
          Accept: "image/png, image/jpeg, image/webp",
          "Accept-Encoding": "identity",
          "User-Agent": USER_AGENT,
        },
        signal: sig,
      })
      if (resp.status >= 300 && resp.status < 400) {
        const loc = resp.headers.get("location")
        if (!loc) throw new Error("media: missing redirect location")
        const next = new URL(loc, currentURL)
        if (u.protocol === "https:" && next.protocol !== "https:") {
          throw new Error("media: blocked https-to-http redirect")
        }
        if (redirects >= 2) throw new Error("media: too many image redirects")
        currentURL = next.toString()
        continue
      }
      break
    }
    if (!resp || resp.status !== 200) {
      throw new Error(`media: remote image HTTP ${resp?.status ?? 0}`)
    }
    const remain = Math.min(MAX_SINGLE_IMAGE_BYTES, MAX_TOTAL_IMAGE_BYTES - usedBytes)
    const buf = new Uint8Array(await resp.arrayBuffer())
    if (buf.length === 0 || buf.length > remain) {
      throw new Error("media: remote image exceeds byte budget")
    }
    const mimeType = detectMimeType(buf)
    if (!mimeType) throw new Error("media: unsupported remote image format")
    img.data = buf
    img.mimeType = mimeType
    img.remoteURL = ""
    usedBytes += buf.length
  }
}

export class BlobCache {
  constructor(maxEntries = 2048, ttlMs = 15 * 60 * 1000, now = () => Date.now()) {
    this.max = maxEntries > 0 ? maxEntries : 2048
    this.ttlMs = ttlMs > 0 ? ttlMs : 15 * 60 * 1000
    this.now = now
    this.entries = new Map()
  }

  key(scope, mimeType, data) {
    const hash = createHash("sha256").update(data).digest("hex")
    return `${scope}\0${mimeType}\0${hash}`
  }

  get(key) {
    const ent = this.entries.get(key)
    if (!ent) return null
    if (ent.expiresAt <= this.now()) {
      this.entries.delete(key)
      return null
    }
    // Refresh LRU order
    this.entries.delete(key)
    this.entries.set(key, ent)
    return ent.ref
  }

  put(key, ref) {
    if (!key || !ref?.blobID) return
    if (this.entries.has(key)) this.entries.delete(key)
    while (this.entries.size >= this.max) {
      const oldest = this.entries.keys().next().value
      if (oldest === undefined) break
      this.entries.delete(oldest)
    }
    this.entries.set(key, { ref, expiresAt: this.now() + this.ttlMs })
  }

  deleteScope(accountPrefix) {
    const prefix = `${accountPrefix}:`
    for (const k of [...this.entries.keys()]) {
      if (k.startsWith(prefix)) this.entries.delete(k)
    }
  }
}

export class MediaUploader {
  constructor({ origin = DEFAULT_UPLOAD_ORIGIN, fetchImpl = globalThis.fetch, cache = new BlobCache() } = {}) {
    this.origin = origin.replace(/\/+$/, "")
    this.fetchImpl = fetchImpl
    this.cache = cache
  }

  async uploadBatch({ accountScope = "", accessToken, images = [], signal }) {
    if (!images.length) return []
    if (!accessToken || /[\s\r\n]/.test(accessToken)) {
      throw new Error("media: access token required for upload")
    }
    const originURL = new URL(this.origin)
    const results = new Array(images.length)
    const pending = []

    for (let i = 0; i < images.length; i++) {
      const img = images[i]
      if (!img?.data?.length || !img.mimeType) {
        throw new Error("media: unhydrated image input")
      }
      let cacheKey = ""
      if (this.cache && accountScope) {
        cacheKey = this.cache.key(accountScope, img.mimeType, img.data)
        const hit = this.cache.get(cacheKey)
        if (hit) {
          results[i] = hit
          continue
        }
      }
      pending.push({ index: i, key: cacheKey, img })
    }

    if (pending.length === 0) return results

    // Bounded concurrency of 4
    let nextIdx = 0
    const workers = []
    const workerCount = Math.min(4, pending.length)
    for (let w = 0; w < workerCount; w++) {
      workers.push(
        (async () => {
          while (nextIdx < pending.length) {
            const job = pending[nextIdx++]
            const ref = await this._uploadOne(originURL, accessToken, job.img, signal)
            results[job.index] = ref
            if (this.cache && job.key) this.cache.put(job.key, ref)
          }
        })(),
      )
    }
    await Promise.all(workers)
    return results
  }

  async _uploadOne(originURL, accessToken, img, signal) {
    const startURL = `${originURL.origin}/upload/`
    const resp1 = await this.fetchImpl(startURL, {
      method: "POST",
      headers: {
        Authorization: `Bearer ${accessToken}`,
        "Push-Id": UPLOAD_PUSH_ID,
        "X-Tenant-Id": UPLOAD_TENANT_ID,
        "X-Goog-Upload-Protocol": "resumable",
        "X-Goog-Upload-Command": "start",
        "X-Goog-Upload-Content-Type": img.mimeType,
        "X-Goog-Upload-Content-Length": String(img.data.length),
        "User-Agent": USER_AGENT,
      },
      signal,
    })
    await resp1.arrayBuffer().catch(() => {})
    if (resp1.status !== 200) {
      throw new Error(`media: upload start rejected (HTTP ${resp1.status})`)
    }
    if ((resp1.headers.get("x-goog-upload-status") ?? "").toLowerCase() !== "active") {
      throw new Error("media: upload start status not active")
    }
    const locRaw = resp1.headers.get("x-goog-upload-url") ?? ""
    let locURL
    try {
      locURL = new URL(locRaw)
    } catch {
      throw new Error("media: upload location host mismatch")
    }
    if (locURL.protocol !== originURL.protocol || locURL.host !== originURL.host || !locURL.pathname.startsWith("/upload/")) {
      throw new Error("media: upload location host mismatch")
    }

    const resp2 = await this.fetchImpl(locURL.toString(), {
      method: "PUT",
      headers: {
        "X-Goog-Upload-Protocol": "resumable",
        "X-Goog-Upload-Command": "upload, finalize",
        "X-Goog-Upload-Offset": "0",
        "Content-Length": String(img.data.length),
        "User-Agent": USER_AGENT,
      },
      body: img.data,
      signal,
    })
    const blobID = (await resp2.text()).slice(0, 4097)
    if (resp2.status !== 200 || (resp2.headers.get("x-goog-upload-status") ?? "").toLowerCase() !== "final") {
      throw new Error(`media: upload finalize rejected (HTTP ${resp2.status})`)
    }
    if (!blobID || blobID.length > 4096 || /[\s\r\n]/.test(blobID)) {
      throw new Error("media: invalid blob id returned by upload")
    }
    return { blobID, mimeType: img.mimeType }
  }
}

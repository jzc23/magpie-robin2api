// 5-byte gRPC length-prefixed framing and HTTP/2 gRPC transport (node:http2).
// Ported from Robin2API (internal/wire/grpcframe.go & HTTP/2 RPC transport).

import http2 from "node:http2"
import { MAX_MESSAGE_BYTES } from "./proto.mjs"

export function frameGRPC(payload) {
  const buf = payload ? (payload instanceof Uint8Array ? payload : new Uint8Array(payload)) : new Uint8Array(0)
  if (buf.length > MAX_MESSAGE_BYTES) {
    throw new Error("wire: gRPC frame payload exceeds 16 MiB")
  }
  const out = new Uint8Array(5 + buf.length)
  out[0] = 0 // uncompressed
  const view = new DataView(out.buffer, out.byteOffset, 5)
  view.setUint32(1, buf.length, false)
  out.set(buf, 5)
  return out
}

export class StreamFrameDecoder {
  constructor(maxBytes = MAX_MESSAGE_BYTES) {
    this.maxBytes = maxBytes > 0 && maxBytes <= MAX_MESSAGE_BYTES ? maxBytes : MAX_MESSAGE_BYTES
    this.hdr = new Uint8Array(5)
    this.hdrFilled = 0
    this.expectLen = 0
    this.readingBody = false
    this.bodyBuf = null
    this.bodyFilled = 0
    this.closed = false
  }

  feed(input) {
    if (this.closed) {
      throw new Error("wire: frame decoder already closed")
    }
    const chunk = input instanceof Uint8Array ? input : new Uint8Array(input)
    const frames = []
    let off = 0
    while (off < chunk.length) {
      if (!this.readingBody) {
        const need = 5 - this.hdrFilled
        const take = Math.min(need, chunk.length - off)
        this.hdr.set(chunk.subarray(off, off + take), this.hdrFilled)
        this.hdrFilled += take
        off += take
        if (this.hdrFilled < 5) continue
        if (this.hdr[0] !== 0) {
          throw new Error("wire: compressed gRPC frames are unsupported")
        }
        const view = new DataView(this.hdr.buffer, this.hdr.byteOffset, 5)
        const length = view.getUint32(1, false)
        if (length > this.maxBytes) {
          throw new Error("wire: gRPC frame exceeds configured budget")
        }
        this.hdrFilled = 0
        if (length === 0) {
          frames.push(new Uint8Array(0))
          continue
        }
        this.expectLen = length
        this.readingBody = true
        this.bodyBuf = new Uint8Array(length)
        this.bodyFilled = 0
        continue
      }
      const need = this.expectLen - this.bodyFilled
      const take = Math.min(need, chunk.length - off)
      this.bodyBuf.set(chunk.subarray(off, off + take), this.bodyFilled)
      this.bodyFilled += take
      off += take
      if (this.bodyFilled === this.expectLen) {
        frames.push(this.bodyBuf)
        this.bodyBuf = null
        this.bodyFilled = 0
        this.expectLen = 0
        this.readingBody = false
      }
    }
    return frames
  }

  finish() {
    this.closed = true
    if (this.hdrFilled > 0 || this.readingBody) {
      throw new Error("wire: truncated gRPC frame at stream end")
    }
  }
}

function parseGrpcStatus(headers, trailers) {
  const raw = trailers?.["grpc-status"] ?? headers?.["grpc-status"]
  if (raw === undefined || raw === null || raw === "") return -1
  const n = Number.parseInt(String(raw).trim(), 10)
  return Number.isInteger(n) && n >= 0 && n <= 16 ? n : -1
}

function parseGrpcMessage(headers, trailers) {
  const raw = trailers?.["grpc-message"] ?? headers?.["grpc-message"]
  if (!raw) return ""
  try {
    return decodeURIComponent(String(raw))
  } catch {
    return String(raw)
  }
}

function safeCloseSession(session) {
  try {
    session.close()
  } catch {}
  try {
    session.destroy()
  } catch {}
}

/**
 * Performs a unary HTTP/2 gRPC call (e.g., GetUserStatus, GetUsageInfo, Terms, DeleteConversation).
 */
export function grpcUnary({
  origin,
  path,
  accessToken,
  payload = null,
  timeoutMs = 10_000,
  userAgent = "Robin2API/1.0",
  signal,
  connect = (u) => http2.connect(u),
  maxResponseBytes = 1024 * 1024,
}) {
  if (!accessToken || /[\s\r\n]/.test(accessToken)) {
    return Promise.reject(Object.assign(new Error("missing access token"), { code: "ROBIN_OAUTH_CODE_MISSING", status: 401 }))
  }
  const framed = frameGRPC(payload)
  const u = new URL(origin)
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(Object.assign(new Error("request aborted"), { name: "AbortError", code: "ROBIN_CLIENT_ABORTED", status: 499 }))
      return
    }
    let settled = false
    let respHeaders = {}
    let respTrailers = {}
    const chunks = []
    let totalBytes = 0
    const session = connect(u.origin)
    let req = null

    const cleanup = () => {
      clearTimeout(timer)
      signal?.removeEventListener("abort", onAbort)
      safeCloseSession(session)
    }
    const fail = (err) => {
      if (settled) return
      settled = true
      cleanup()
      reject(err)
    }
    const onAbort = () => {
      try {
        req?.close(http2.constants.NGHTTP2_CANCEL)
      } catch {}
      fail(Object.assign(new Error("request aborted"), { name: "AbortError", code: "ROBIN_CLIENT_ABORTED", status: 499 }))
    }
    const timer = setTimeout(() => {
      try {
        req?.close(http2.constants.NGHTTP2_CANCEL)
      } catch {}
      fail(Object.assign(new Error(`gRPC call timed out after ${timeoutMs}ms`), { name: "TimeoutError", code: "ROBIN_RPC_DIAL_FAIL", status: 504 }))
    }, timeoutMs)
    timer.unref?.()
    signal?.addEventListener("abort", onAbort, { once: true })

    session.on("error", (err) => fail(Object.assign(new Error(err?.message ?? String(err)), { code: "ROBIN_RPC_DIAL_FAIL", status: 502 })))

    try {
      req = session.request({
        ":method": "POST",
        ":path": path,
        authorization: `Bearer ${accessToken}`,
        "content-type": "application/grpc",
        te: "trailers",
        "grpc-timeout": `${Math.max(1, Math.trunc(timeoutMs))}m`,
        "user-agent": userAgent,
      })
    } catch (err) {
      fail(Object.assign(new Error(err?.message ?? String(err)), { code: "ROBIN_RPC_DIAL_FAIL", status: 502 }))
      return
    }

    req.on("error", (err) => fail(Object.assign(new Error(err?.message ?? String(err)), { code: "ROBIN_RPC_STREAM_ERR", status: 502 })))
    req.on("response", (h) => {
      respHeaders = h ?? {}
    })
    req.on("trailers", (t) => {
      respTrailers = t ?? {}
    })
    req.on("data", (chunk) => {
      const buf = chunk instanceof Uint8Array ? chunk : new Uint8Array(chunk)
      if (totalBytes + buf.length > maxResponseBytes) {
        const take = Math.max(0, maxResponseBytes - totalBytes)
        if (take > 0) chunks.push(buf.subarray(0, take))
        totalBytes = maxResponseBytes
        return
      }
      chunks.push(buf)
      totalBytes += buf.length
    })
    req.on("end", () => {
      if (settled) return
      settled = true
      cleanup()
      const status = Number(respHeaders[":status"] ?? 0)
      const grpcStatus = parseGrpcStatus(respHeaders, respTrailers)
      const grpcMessage = parseGrpcMessage(respHeaders, respTrailers)
      const body = new Uint8Array(totalBytes)
      let off = 0
      for (const c of chunks) {
        body.set(c, off)
        off += c.length
      }
      resolve({ status, grpcStatus, grpcMessage, body, headers: respHeaders, trailers: respTrailers })
    })

    req.end(Buffer.from(framed.buffer, framed.byteOffset, framed.byteLength))
  })
}

/**
 * Executes a streaming HTTP/2 gRPC call (ProcessQuery) with incremental frame decoding
 * and support for clean early termination (post-complete idle grace or hallucination cutoff).
 */
export function grpcStream({
  origin,
  path,
  accessToken,
  body,
  timeoutMs = 10 * 60 * 1000,
  userAgent = "Robin2API/1.0",
  signal,
  connect = (u) => http2.connect(u),
  onHeaders,
  onFrame,
  maxFrameBytes = MAX_MESSAGE_BYTES,
}) {
  const u = new URL(origin)
  return new Promise((resolve, reject) => {
    if (signal?.aborted) {
      reject(Object.assign(new Error("client aborted"), { name: "AbortError", code: "ROBIN_CLIENT_ABORTED", status: 499 }))
      return
    }
    let settled = false
    let earlyStopped = false
    let respHeaders = {}
    let respTrailers = {}
    let httpStatus = 0
    const decoder = new StreamFrameDecoder(maxFrameBytes)
    const session = connect(u.origin)
    let req = null

    const cleanup = () => {
      clearTimeout(timer)
      signal?.removeEventListener("abort", onAbort)
      safeCloseSession(session)
    }

    const stopEarly = () => {
      if (settled) return
      earlyStopped = true
      settled = true
      try {
        req?.close(http2.constants.NGHTTP2_CANCEL)
      } catch {}
      cleanup()
      resolve({
        status: httpStatus || 200,
        grpcStatus: 0,
        grpcMessage: "",
        earlyStopped: true,
        headers: respHeaders,
        trailers: respTrailers,
      })
    }

    const abortWithError = (err) => {
      if (settled) return
      settled = true
      try {
        req?.close(http2.constants.NGHTTP2_CANCEL)
      } catch {}
      cleanup()
      reject(err)
    }

    const onAbort = () => {
      abortWithError(Object.assign(new Error("client aborted"), { name: "AbortError", code: "ROBIN_CLIENT_ABORTED", status: 499 }))
    }

    const timer = setTimeout(() => {
      abortWithError(Object.assign(new Error("turn timed out"), { name: "TimeoutError", code: "ROBIN_TURN_TIMEOUT", status: 504 }))
    }, timeoutMs)
    timer.unref?.()
    signal?.addEventListener("abort", onAbort, { once: true })

    session.on("error", (err) => {
      if (earlyStopped) return
      abortWithError(Object.assign(new Error(err?.message ?? String(err)), { code: "ROBIN_UPSTREAM_DIAL_FAIL", status: 502 }))
    })

    try {
      req = session.request({
        ":method": "POST",
        ":path": path,
        authorization: `Bearer ${accessToken}`,
        "content-type": "application/grpc",
        te: "trailers",
        "grpc-timeout": `${Math.max(1, Math.trunc(timeoutMs))}m`,
        "user-agent": userAgent,
      })
    } catch (err) {
      abortWithError(Object.assign(new Error(err?.message ?? String(err)), { code: "ROBIN_UPSTREAM_DIAL_FAIL", status: 502 }))
      return
    }

    const ctrl = { stopEarly, abortWithError }

    req.on("error", (err) => {
      if (earlyStopped) return
      abortWithError(Object.assign(new Error(err?.message ?? String(err)), { code: "ROBIN_STREAM_BROKEN", status: 502 }))
    })

    req.on("response", (h) => {
      if (settled) return
      respHeaders = h ?? {}
      httpStatus = Number(respHeaders[":status"] ?? 0)
      try {
        onHeaders?.(httpStatus, respHeaders, ctrl)
      } catch (err) {
        abortWithError(err)
      }
    })

    req.on("trailers", (t) => {
      respTrailers = t ?? {}
    })

    req.on("data", (chunk) => {
      if (settled) return
      if (httpStatus && httpStatus !== 200) return
      let frames
      try {
        frames = decoder.feed(chunk)
      } catch (err) {
        abortWithError(Object.assign(new Error(err?.message ?? "corrupt gRPC frame"), { code: "ROBIN_FRAME_CORRUPT", status: 502 }))
        return
      }
      for (const fBytes of frames) {
        if (settled) return
        try {
          onFrame?.(fBytes, ctrl)
        } catch (err) {
          abortWithError(err)
          return
        }
      }
    })

    req.on("end", () => {
      if (settled) return
      if (httpStatus === 200) {
        try {
          decoder.finish()
        } catch (err) {
          abortWithError(Object.assign(new Error(err?.message ?? "truncated gRPC frame"), { code: "ROBIN_FRAME_CORRUPT", status: 502 }))
          return
        }
      }
      settled = true
      cleanup()
      const rawGs = parseGrpcStatus(respHeaders, respTrailers)
      const grpcStatus = rawGs >= 0 ? rawGs : 0
      const grpcMessage = parseGrpcMessage(respHeaders, respTrailers)
      resolve({
        status: httpStatus,
        grpcStatus,
        grpcMessage,
        earlyStopped: false,
        headers: respHeaders,
        trailers: respTrailers,
      })
    })

    const buf = body instanceof Uint8Array ? Buffer.from(body.buffer, body.byteOffset, body.byteLength) : Buffer.from(body ?? "")
    req.end(buf)
  })
}

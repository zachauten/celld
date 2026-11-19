// Copyright 2026 Deno Land Inc. Apache-2.0 license.
"use strict";

(() => {
  if (__celld.__sipModule) return;

  const COMPACT_HEADERS = {
    v: "via",
    f: "from",
    t: "to",
    i: "call-id",
    m: "contact",
    l: "content-length",
    c: "content-type",
    s: "subject",
    k: "supported",
  };

  function normalizeHeaderName(name) {
    const lower = String(name).trim().toLowerCase();
    return COMPACT_HEADERS[lower] || lower;
  }

  // Enumerable function-valued brand so V8 structured clone throws and RPC
  // serialization takes the __stubLift / __stubRevive path instead of
  // flattening SIP classes into plain objects.
  const _noClone = () => {};
  const _encoder = new TextEncoder();
  const _decoder = new TextDecoder();

  class SipHeaders {
    constructor(init) {
      this.__celldHost = _noClone;
      this._headers = [];
      if (init) {
        if (init instanceof SipHeaders) {
          this._headers = init._headers.map(([k, v]) => [k, v]);
        } else if (Array.isArray(init)) {
          for (const item of init) {
            if (Array.isArray(item) && item.length >= 2) {
              this.append(item[0], item[1]);
            }
          }
        } else if (typeof init === "object") {
          for (const [k, v] of Object.entries(init)) {
            if (Array.isArray(v)) {
              for (const sub of v) this.append(k, sub);
            } else if (v !== undefined && v !== null) {
              this.append(k, String(v));
            }
          }
        }
      }
    }

    append(name, value) {
      this._headers.push([String(name), String(value)]);
    }

    set(name, value) {
      this.delete(name);
      this.append(name, value);
    }

    get(name) {
      const norm = normalizeHeaderName(name);
      for (const [k, v] of this._headers) {
        if (normalizeHeaderName(k) === norm) {
          return v;
        }
      }
      return null;
    }

    getAll(name) {
      const norm = normalizeHeaderName(name);
      const res = [];
      for (const [k, v] of this._headers) {
        if (normalizeHeaderName(k) === norm) {
          res.push(v);
        }
      }
      return res;
    }

    has(name) {
      const norm = normalizeHeaderName(name);
      for (const [k] of this._headers) {
        if (normalizeHeaderName(k) === norm) {
          return true;
        }
      }
      return false;
    }

    delete(name) {
      const norm = normalizeHeaderName(name);
      this._headers = this._headers.filter(([k]) => normalizeHeaderName(k) !== norm);
    }

    forEach(callback, thisArg) {
      for (const [k, v] of this._headers) {
        callback.call(thisArg, v, k, this);
      }
    }

    *entries() {
      for (const [k, v] of this._headers) {
        yield [k, v];
      }
    }

    *keys() {
      for (const [k] of this._headers) {
        yield k;
      }
    }

    *values() {
      for (const [, v] of this._headers) {
        yield v;
      }
    }

    [Symbol.iterator]() {
      return this.entries();
    }
  }

  function toUint8Array(body) {
    if (body === undefined || body === null) {
      return new Uint8Array(0);
    }
    if (body instanceof Uint8Array) {
      return body;
    }
    if (body instanceof ArrayBuffer) {
      return new Uint8Array(body);
    }
    if (typeof body === "string") {
      return _encoder.encode(body);
    }
    return _encoder.encode(String(body));
  }

  class SipRequest {
    constructor(input, maybeUriOrInit, maybeInit) {
      let method;
      let uri;
      let init;
      if (typeof maybeUriOrInit === "string") {
        method = input;
        uri = maybeUriOrInit;
        init = maybeInit || {};
      } else {
        uri = input;
        init = maybeUriOrInit || {};
        method = init.method || "INVITE";
      }
      if (!method || !uri) {
        throw new TypeError("SipRequest requires method and URI");
      }
      this.__celldHost = _noClone;
      this.method = String(method).toUpperCase();
      this.uri = String(uri);
      this.headers = new SipHeaders(init.headers);
      this._bodyBytes = toUint8Array(init.body);
      this.transport = init.transport || "udp";
      this.remoteAddress = init.remoteAddress || "127.0.0.1:5060";
      this.txId = init.txId || 0;
      this.peer = init.peer;
    }

    get body() {
      return this._bodyBytes;
    }

    get callId() {
      return this.headers.get("call-id");
    }

    get cseq() {
      return this.headers.get("cseq");
    }

    bytes() {
      return this._bodyBytes;
    }

    async text() {
      return _decoder.decode(this._bodyBytes);
    }

    async json() {
      const txt = await this.text();
      return JSON.parse(txt);
    }

    async arrayBuffer() {
      return this._bodyBytes.buffer.slice(
        this._bodyBytes.byteOffset,
        this._bodyBytes.byteOffset + this._bodyBytes.byteLength
      );
    }

    createResponse(status, maybeReasonOrInit = {}, maybeHeaders, maybeBody) {
      if (typeof maybeReasonOrInit === "string") {
        let init = { reason: maybeReasonOrInit, request: this };
        if (maybeHeaders && typeof maybeHeaders === "object" && !(maybeHeaders instanceof Uint8Array)) {
          init.headers = maybeHeaders;
          init.body = maybeBody;
        } else if (maybeHeaders !== undefined) {
          init.body = maybeHeaders;
        }
        return new SipResponse(status, init);
      }
      return new SipResponse(status, { ...maybeReasonOrInit, request: this });
    }

    async respond(response) {
      if (!this.txId) {
        throw new Error("Cannot respond to request with no transaction ID");
      }
      if (!(response instanceof SipResponse)) {
        throw new TypeError("respond() expects a SipResponse instance");
      }
      const raw = {
        status: response.status,
        reason: response.reason,
        headers: [...response.headers],
      };
      await __sip_respond(this.txId, JSON.stringify(raw), response._bodyBytes);
    }

    async reply(status, maybeReasonOrInit = {}, maybeHeaders, maybeBody) {
      const res = this.createResponse(status, maybeReasonOrInit, maybeHeaders, maybeBody);
      await this.respond(res);
      return res;
    }
  }

  class SipResponse {
    constructor(status, maybeReasonOrInit = {}, maybeHeaders, maybeBody) {
      if (typeof status !== "number" || status < 100 || status > 699) {
        throw new RangeError(`Invalid SIP status code: ${status}`);
      }
      this.__celldHost = _noClone;
      this.status = status;

      let init = {};
      if (typeof maybeReasonOrInit === "string") {
        init.reason = maybeReasonOrInit;
        if (maybeHeaders && typeof maybeHeaders === "object" && !(maybeHeaders instanceof Uint8Array)) {
          init.headers = maybeHeaders;
          init.body = maybeBody;
        } else if (maybeHeaders !== undefined) {
          init.body = maybeHeaders;
        }
      } else if (maybeReasonOrInit && typeof maybeReasonOrInit === "object") {
        init = maybeReasonOrInit;
      }

      this.reason = init.reason || defaultReason(status);
      this.headers = new SipHeaders(init.headers);
      this._bodyBytes = toUint8Array(init.body);

      // Copy required headers from request if provided (RFC 3261 Section 8.2.6)
      if (init.request && init.request instanceof SipRequest) {
        const req = init.request;
        // 1. Copy all Via headers in order
        if (!this.headers.has("via")) {
          for (const via of req.headers.getAll("via")) {
            this.headers.append("Via", via);
          }
        }
        // 2. From
        if (!this.headers.has("from") && req.headers.has("from")) {
          this.headers.set("From", req.headers.get("from"));
        }
        // 3. To (add tag for non-100 if none exists)
        if (!this.headers.has("to") && req.headers.has("to")) {
          let toVal = req.headers.get("to");
          if (this.status !== 100 && !toVal.toLowerCase().includes(";tag=")) {
            const randBytes = new Uint8Array(4);
            if (globalThis.crypto && crypto.getRandomValues) {
              crypto.getRandomValues(randBytes);
            }
            const randomTag = Array.from(
              randBytes,
              (b) => b.toString(16).padStart(2, "0")
            ).join("");
            toVal += `;tag=${randomTag}`;
          }
          this.headers.set("To", toVal);
        }
        // 4. Call-ID
        if (!this.headers.has("call-id") && req.headers.has("call-id")) {
          this.headers.set("Call-ID", req.headers.get("call-id"));
        }
        // 5. CSeq
        if (!this.headers.has("cseq") && req.headers.has("cseq")) {
          this.headers.set("CSeq", req.headers.get("cseq"));
        }
      }
    }

    get body() {
      return this._bodyBytes;
    }

    get ok() {
      return this.status >= 200 && this.status < 300;
    }

    bytes() {
      return this._bodyBytes;
    }

    async text() {
      return _decoder.decode(this._bodyBytes);
    }

    async json() {
      const txt = await this.text();
      return JSON.parse(txt);
    }

    async arrayBuffer() {
      return this._bodyBytes.buffer.slice(
        this._bodyBytes.byteOffset,
        this._bodyBytes.byteOffset + this._bodyBytes.byteLength
      );
    }
  }

  function defaultReason(status) {
    switch (status) {
      case 100: return "Trying";
      case 180: return "Ringing";
      case 183: return "Session Progress";
      case 200: return "OK";
      case 202: return "Accepted";
      case 400: return "Bad Request";
      case 401: return "Unauthorized";
      case 403: return "Forbidden";
      case 404: return "Not Found";
      case 405: return "Method Not Allowed";
      case 408: return "Request Timeout";
      case 486: return "Busy Here";
      case 487: return "Request Terminated";
      case 500: return "Server Internal Error";
      case 501: return "Not Implemented";
      case 503: return "Service Unavailable";
      default: return "Status " + status;
    }
  }

  async function send(request, options = {}) {
    if (!(request instanceof SipRequest)) {
      throw new TypeError("send() expects a SipRequest instance");
    }
    const rawReq = {
      method: request.method,
      uri: request.uri,
      version: "SIP/2.0",
      headers: [...request.headers],
    };
    const framed = await __sip_send(
      JSON.stringify(rawReq),
      options.destination || null,
      options.transport || null,
      request._bodyBytes
    );
    const metaLen = new DataView(
      framed.buffer,
      framed.byteOffset,
      4
    ).getUint32(0, true);
    const meta = JSON.parse(_decoder.decode(framed.subarray(4, 4 + metaLen)));
    return new SipResponse(meta.status, {
      reason: meta.reason,
      headers: meta.headers,
      body: framed.subarray(4 + metaLen),
    });
  }

  const sipModule = {
    SipHeaders,
    SipRequest,
    SipResponse,
    send,
  };

  __celld.__sipModule = sipModule;
  __celld.SipHeaders = SipHeaders;
  __celld.SipRequest = SipRequest;
  __celld.SipResponse = SipResponse;
})();

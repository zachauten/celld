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

  const DIALOG_METHODS = new Set(["INVITE", "SUBSCRIBE", "REFER", "NOTIFY"]);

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
      // The tag for the To header of every response, when the request has none.
      this._toTag = init.toTag || undefined;
      // Set by the runtime alone, when it reports the end of a call itself.
      this.synthetic = init.synthetic === true;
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
      // The runtime has already answered these, so there is nothing left to send.
      if (this.synthetic || (!this.txId && this.method === "CANCEL")) return;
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
      // Who sent it, when `send()` received it.
      this.peer = init.peer;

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
          // Only what follows the brackets belongs to the header.
          const params = toVal.slice(toVal.lastIndexOf(">") + 1);
          if (this.status !== 100 && !/;\s*tag\s*=/i.test(params)) {
            req._toTag ??= generateHex(4);
            toVal += `;tag=${req._toTag}`;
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
        // 6. The recorded route, when this response can create a dialog
        // (RFC 3261 Section 12.1.1). Without it, later requests skip the proxies.
        if (
          status > 100 && status < 300 && DIALOG_METHODS.has(req.method) &&
          !this.headers.has("record-route")
        ) {
          for (const route of req.headers.getAll("record-route")) {
            this.headers.append("Record-Route", route);
          }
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
      case 181: return "Call Is Being Forwarded";
      case 182: return "Queued";
      case 183: return "Session Progress";
      case 200: return "OK";
      case 202: return "Accepted";
      case 400: return "Bad Request";
      case 401: return "Unauthorized";
      case 403: return "Forbidden";
      case 404: return "Not Found";
      case 405: return "Method Not Allowed";
      case 408: return "Request Timeout";
      case 480: return "Temporarily Unavailable";
      case 481: return "Call/Transaction Does Not Exist";
      case 486: return "Busy Here";
      case 487: return "Request Terminated";
      case 488: return "Not Acceptable Here";
      case 500: return "Server Internal Error";
      case 501: return "Not Implemented";
      case 503: return "Service Unavailable";
      default: return "Status " + status;
    }
  }

  function generateHex(bytes = 4) {
    const buf = new Uint8Array(bytes);
    if (globalThis.crypto && crypto.getRandomValues) {
      crypto.getRandomValues(buf);
    }
    return Array.from(buf, (b) => b.toString(16).padStart(2, "0")).join("");
  }

  function extractCSeqNumber(cseqHeader) {
    const match = String(cseqHeader || "").trim().match(/^(\d+)/);
    const parsed = match ? parseInt(match[1], 10) : 1;
    return Number.isFinite(parsed) && parsed > 0 ? parsed : 1;
  }

  function parseSemicolonParams(str) {
    const params = {};
    if (!str) return params;
    for (const part of str.split(";")) {
      const trimmed = part.trim();
      if (!trimmed) continue;
      const eq = trimmed.indexOf("=");
      if (eq >= 0) {
        const k = trimmed.slice(0, eq).trim().toLowerCase();
        let v = trimmed.slice(eq + 1).trim();
        if (v.length >= 2 && v.startsWith('"') && v.endsWith('"')) {
          v = v.slice(1, -1);
        }
        if (k) params[k] = v;
      } else {
        params[trimmed.toLowerCase()] = "";
      }
    }
    return params;
  }

  class SipUri {
    constructor(input) {
      if (input instanceof SipUri) {
        this.scheme = input.scheme;
        this.user = input.user;
        this.host = input.host;
        this.port = input.port;
        this.hasExplicitPort = input.hasExplicitPort;
        this.hostPort = input.hostPort;
        this.uri = input.uri;
        this.displayName = input.displayName;
        this.tag = input.tag;
        this.params = { ...input.params };
        this.uriParams = { ...input.uriParams };
        return;
      }
      if (typeof input !== "string" || !input.trim()) {
        throw new TypeError("SipUri requires a non-empty SIP URI or Name-Addr string.");
      }
      const str = input.trim();
      let displayName = null;
      let rawUri = str;
      let headerParamsStr = "";

      const ltIdx = str.indexOf("<");
      const gtIdx = ltIdx >= 0 ? str.indexOf(">", ltIdx + 1) : -1;
      if (ltIdx >= 0 && gtIdx > ltIdx) {
        const before = str.slice(0, ltIdx).trim();
        if (before) {
          displayName =
            before.length >= 2 && before.startsWith('"') && before.endsWith('"')
              ? before.slice(1, -1)
              : before;
        }
        rawUri = str.slice(ltIdx + 1, gtIdx).trim();
        headerParamsStr = str.slice(gtIdx + 1).trim();
      } else {
        const semiIdx = str.indexOf(";");
        if (semiIdx >= 0) {
          rawUri = str.slice(0, semiIdx).trim();
          headerParamsStr = str.slice(semiIdx).trim();
        }
      }

      const schemeMatch = /^(sips?):/i.exec(rawUri);
      if (!schemeMatch) {
        throw new TypeError(`Invalid SIP URI (expected sip: or sips: scheme): ${input}`);
      }
      const scheme = schemeMatch[1].toLowerCase();
      const afterScheme = rawUri.slice(schemeMatch[0].length);
      const qIdx = afterScheme.indexOf("?");
      const withoutQuery = qIdx >= 0 ? afterScheme.slice(0, qIdx) : afterScheme;
      const uriSemiIdx = withoutQuery.indexOf(";");
      const authority = uriSemiIdx >= 0 ? withoutQuery.slice(0, uriSemiIdx) : withoutQuery;
      const uriParamsStr = uriSemiIdx >= 0 ? withoutQuery.slice(uriSemiIdx) : "";

      let user = null;
      let hostPortPart = authority;
      const atIdx = authority.lastIndexOf("@");
      if (atIdx >= 0) {
        user = authority.slice(0, atIdx) || null;
        hostPortPart = authority.slice(atIdx + 1);
      }

      let host = "";
      let port = scheme === "sips" ? 5061 : 5060;
      let hasExplicitPort = false;

      if (hostPortPart.startsWith("[")) {
        const closeBracket = hostPortPart.indexOf("]");
        if (closeBracket < 0) {
          throw new TypeError(`Invalid IPv6 host in SIP URI: ${input}`);
        }
        host = hostPortPart.slice(0, closeBracket + 1);
        const rest = hostPortPart.slice(closeBracket + 1);
        if (rest.startsWith(":")) {
          const parsedPort = Number.parseInt(rest.slice(1), 10);
          if (!Number.isInteger(parsedPort) || parsedPort <= 0 || parsedPort > 65535) {
            throw new TypeError(`Invalid port in SIP URI: ${input}`);
          }
          port = parsedPort;
          hasExplicitPort = true;
        }
      } else {
        const colonIdx = hostPortPart.lastIndexOf(":");
        if (colonIdx >= 0) {
          host = hostPortPart.slice(0, colonIdx);
          const parsedPort = Number.parseInt(hostPortPart.slice(colonIdx + 1), 10);
          if (!Number.isInteger(parsedPort) || parsedPort <= 0 || parsedPort > 65535) {
            throw new TypeError(`Invalid port in SIP URI: ${input}`);
          }
          port = parsedPort;
          hasExplicitPort = true;
        } else {
          host = hostPortPart;
        }
      }

      if (!host) {
        throw new TypeError(`Missing host in SIP URI: ${input}`);
      }

      const headerParams = parseSemicolonParams(headerParamsStr);
      const uriParams = parseSemicolonParams(uriParamsStr);

      this.scheme = scheme;
      this.user = user;
      this.host = host;
      this.port = port;
      this.hasExplicitPort = hasExplicitPort;
      this.hostPort = `${host}:${port}`;
      this.uri = rawUri;
      this.displayName = displayName;
      this.tag = headerParams.tag ?? null;
      this.params = headerParams;
      this.uriParams = uriParams;
    }

    static parse(input) {
      if (input instanceof SipUri) return input;
      if (typeof input !== "string" || !input.trim()) return null;
      try {
        return new SipUri(input);
      } catch {
        return null;
      }
    }

    toString() {
      return this.uri;
    }
  }

  async function hashHex(algorithm, input) {
    const norm = String(algorithm || "MD5").toUpperCase().replace(/-SESS$/, "");
    const subtleAlg = norm === "SHA-256" || norm === "SHA256" ? "SHA-256" : "MD5";
    const digest = await crypto.subtle.digest(subtleAlg, _encoder.encode(input));
    return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, "0")).join("");
  }

  function parseDigestChallenge(headerVal) {
    if (!headerVal) return null;
    const trimmed = String(headerVal).trim();
    if (!/^digest\s+/i.test(trimmed)) return null;
    const rest = trimmed.replace(/^digest\s+/i, "");
    const params = {};
    const re = /([a-zA-Z0-9_-]+)\s*=\s*(?:"([^"]*)"|([^,\s]+))/g;
    let match;
    while ((match = re.exec(rest)) !== null) {
      params[match[1].toLowerCase()] = match[2] !== undefined ? match[2] : match[3];
    }
    return params;
  }

  async function buildDigestAuthHeader({ challengeHeader, username, password, method, uri }) {
    const params = parseDigestChallenge(challengeHeader);
    if (!params?.realm || !params?.nonce) return null;
    const rawAlg = (params.algorithm || "MD5").toUpperCase();
    const isSess = rawAlg.endsWith("-SESS");

    let ha1 = await hashHex(rawAlg, `${username}:${params.realm}:${password}`);
    const ha2 = await hashHex(rawAlg, `${method}:${uri}`);
    const useAuthQop = (params.qop || "")
      .split(",")
      .map((q) => q.trim().toLowerCase())
      .includes("auth");
    const cnonce = generateHex(4);
    const nc = "00000001";

    if (isSess) {
      ha1 = await hashHex(rawAlg, `${ha1}:${params.nonce}:${cnonce}`);
    }
    const response = useAuthQop
      ? await hashHex(rawAlg, `${ha1}:${params.nonce}:${nc}:${cnonce}:auth:${ha2}`)
      : await hashHex(rawAlg, `${ha1}:${params.nonce}:${ha2}`);

    const parts = [
      `username="${username}"`,
      `realm="${params.realm}"`,
      `nonce="${params.nonce}"`,
      `uri="${uri}"`,
      `response="${response}"`,
    ];
    if (params.algorithm) parts.push(`algorithm=${params.algorithm}`);
    if (params.opaque !== undefined) parts.push(`opaque="${params.opaque}"`);
    if (useAuthQop) parts.push(`qop=auth`, `nc=${nc}`, `cnonce="${cnonce}"`);
    return `Digest ${parts.join(", ")}`;
  }

  function parseFramedResponse(framed) {
    const metaLen = new DataView(framed.buffer, framed.byteOffset, 4).getUint32(0, true);
    const meta = JSON.parse(_decoder.decode(framed.subarray(4, 4 + metaLen)));
    return new SipResponse(meta.status, {
      reason: meta.reason,
      headers: meta.headers,
      peer: __celld.__sipPeer(meta.peer),
      body: framed.subarray(4 + metaLen),
    });
  }

  async function _sendOnce(request, options, ringTimeoutMs) {
    const { signal, onProvisional } = options;
    signal?.throwIfAborted();
    const id = __sip_send_open();
    // The abort can come from another event, such as the caller's CANCEL. It only
    // wakes the read below, so this function goes on in the event that sent the
    // request.
    const cancel = () => __sip_send_cancel(id);
    signal?.addEventListener("abort", cancel, { once: true });
    let finished = false;
    try {
      const rawReq = {
        method: request.method,
        uri: request.uri,
        version: "SIP/2.0",
        headers: [...request.headers],
      };
      await __sip_send_start(
        id,
        JSON.stringify(rawReq),
        request._bodyBytes,
        options.destination || null,
        options.transport || null,
        ringTimeoutMs ?? null,
      );
      while (true) {
        const response = parseFramedResponse(await __sip_send_next(id));
        signal?.throwIfAborted();
        if (response.status >= 200) {
          finished = true;
          return response;
        }
        await onProvisional?.(response);
      }
    } catch (error) {
      signal?.throwIfAborted();
      if (/ timed out$/.test(error?.message)) {
        throw new DOMException(error.message, "TimeoutError");
      }
      throw error;
    } finally {
      signal?.removeEventListener("abort", cancel);
      // On any other way out, nobody is left to take the call.
      if (!finished) cancel();
      __sip_send_finish(id);
    }
  }

  async function send(request, options = {}) {
    if (!(request instanceof SipRequest)) {
      throw new TypeError("send() expects a SipRequest instance");
    }
    options ??= {};
    const ringTimeoutMs = options.ringTimeoutMs;
    if (ringTimeoutMs !== undefined && !(ringTimeoutMs > 0 && Number.isFinite(ringTimeoutMs))) {
      throw new TypeError("ringTimeoutMs must be a positive number");
    }
    const started = Date.now();
    const res = await _sendOnce(request, options, ringTimeoutMs);
    const auth = options.auth;
    const username = auth?.username ?? auth?.user;
    const password = auth?.password;
    if ((res.status === 401 || res.status === 407) && username && password) {
      const challengeHeader =
        res.status === 401
          ? res.headers.get("WWW-Authenticate")
          : res.headers.get("Proxy-Authenticate");
      const headerValue = await buildDigestAuthHeader({
        challengeHeader,
        username: String(username),
        password: String(password),
        method: request.method,
        uri: request.uri,
      });
      if (headerValue) {
        const retryHeaders = new SipHeaders(request.headers);
        // A new transaction needs a new branch, so let the runtime add its own Via.
        retryHeaders.delete("Via");
        const cseqRaw = retryHeaders.get("CSeq");
        if (cseqRaw) {
          const nextCSeq = extractCSeqNumber(cseqRaw) + 1;
          retryHeaders.set("CSeq", `${nextCSeq} ${request.method}`);
        }
        const authHeaderName =
          res.status === 401 ? "Authorization" : "Proxy-Authorization";
        retryHeaders.set(authHeaderName, headerValue);
        const retryReq = new SipRequest(request.method, request.uri, {
          headers: retryHeaders,
          body: request._bodyBytes,
          transport: request.transport,
          remoteAddress: request.remoteAddress,
        });
        // The phone rings for this attempt, but the caller has waited since the first.
        const left = ringTimeoutMs === undefined
          ? undefined
          : Math.max(1, ringTimeoutMs - (Date.now() - started));
        return await _sendOnce(retryReq, options, left);
      }
    }
    return res;
  }

  class SipDialog {
    constructor(state = {}) {
      this.callId = String(state.callId || "");
      this.localParty = String(state.localParty || "");
      this.remoteParty = String(state.remoteParty || "");
      this.remoteTarget = String(state.remoteTarget || "");
      this.destination = state.destination ? String(state.destination) : "";
      this.transport = state.transport ? String(state.transport) : undefined;
      this.localCSeq = Number.isInteger(state.localCSeq) ? state.localCSeq : 0;
      this.inviteCSeq = Number.isInteger(state.inviteCSeq) ? state.inviteCSeq : 1;
      this.contactHost = state.contactHost ? String(state.contactHost) : "";
      // Dialogs saved before this field existed have no route set.
      this.routeSet = Array.isArray(state.routeSet) ? state.routeSet.map(String) : [];
      this.remoteCSeq = Number.isInteger(state.remoteCSeq) ? state.remoteCSeq : null;
    }

    static generateTag(prefix = "celld") {
      const hex = generateHex(4);
      return prefix ? `${prefix}-${hex}` : hex;
    }

    static fromServerTransaction(request, response) {
      if (!(request instanceof SipRequest)) {
        throw new TypeError("SipDialog.fromServerTransaction() requires a SipRequest.");
      }
      if (!(response instanceof SipResponse)) {
        throw new TypeError("SipDialog.fromServerTransaction() requires a SipResponse.");
      }
      const contactUri = SipUri.parse(request.headers.get("Contact"))?.uri;
      const fromUri = SipUri.parse(request.headers.get("From"))?.uri;
      const remoteTarget = contactUri || fromUri || request.uri;
      const destination =
        request.peer?.remoteAddress ||
        request.remoteAddress ||
        SipUri.parse(remoteTarget)?.hostPort ||
        "";
      return new SipDialog({
        callId: request.headers.get("Call-ID") || "",
        localParty: response.headers.get("To") || request.headers.get("To") || "",
        remoteParty: request.headers.get("From") || "",
        remoteTarget,
        destination,
        transport: request.transport || "udp",
        localCSeq: 0,
        inviteCSeq: extractCSeqNumber(request.headers.get("CSeq")),
        contactHost: request.peer?.localAddress || "",
        routeSet: request.headers.getAll("Record-Route"),
        remoteCSeq: extractCSeqNumber(request.headers.get("CSeq")),
      });
    }

    static fromClientTransaction(inviteRequest, response, sendOptions = {}) {
      if (!(inviteRequest instanceof SipRequest)) {
        throw new TypeError("SipDialog.fromClientTransaction() requires a SipRequest.");
      }
      if (!(response instanceof SipResponse)) {
        throw new TypeError("SipDialog.fromClientTransaction() requires a SipResponse.");
      }
      const contactUri = SipUri.parse(response.headers.get("Contact"))?.uri;
      const remoteTarget = contactUri || inviteRequest.uri;
      const destination =
        sendOptions?.destination ||
        SipUri.parse(remoteTarget)?.hostPort ||
        SipUri.parse(inviteRequest.uri)?.hostPort ||
        "";
      const inviteCSeq = extractCSeqNumber(
        response.headers.get("CSeq") || inviteRequest.headers.get("CSeq"),
      );
      return new SipDialog({
        callId:
          inviteRequest.headers.get("Call-ID") ||
          response.headers.get("Call-ID") ||
          "",
        localParty: inviteRequest.headers.get("From") || "",
        remoteParty: response.headers.get("To") || inviteRequest.headers.get("To") || "",
        remoteTarget,
        destination,
        transport: sendOptions?.transport || undefined,
        localCSeq: inviteCSeq,
        inviteCSeq,
        contactHost: "",
        // The caller sees the recorded route in reverse (RFC 3261 Section 12.1.2).
        routeSet: response.headers.getAll("Record-Route").reverse(),
      });
    }

    static fromJSON(data) {
      if (!data || typeof data !== "object") {
        throw new TypeError("SipDialog.fromJSON() requires an object.");
      }
      return new SipDialog(data);
    }

    toJSON() {
      return {
        callId: this.callId,
        localParty: this.localParty,
        remoteParty: this.remoteParty,
        remoteTarget: this.remoteTarget,
        destination: this.destination,
        transport: this.transport,
        localCSeq: this.localCSeq,
        inviteCSeq: this.inviteCSeq,
        contactHost: this.contactHost,
        routeSet: [...this.routeSet],
        remoteCSeq: this.remoteCSeq,
      };
    }

    // The first route, if it is a strict router (RFC 3261 Section 12.2.1.1).
    // `route_request()` in crates/logic/sip.rs has the same rules.
    _strictRoute() {
      const first = SipUri.parse(this.routeSet[0]);
      return first && !("lr" in first.uriParams) ? first : null;
    }

    createRequest(method, init = {}) {
      const m = String(method || "").toUpperCase();
      if (!m) {
        throw new TypeError("SipDialog.createRequest() requires a SIP method.");
      }
      let cseqNum;
      if (m === "ACK") {
        cseqNum = this.inviteCSeq || this.localCSeq || 1;
      } else {
        this.localCSeq = (this.localCSeq || 0) + 1;
        cseqNum = this.localCSeq;
        if (m === "INVITE") {
          this.inviteCSeq = cseqNum;
        }
      }
      const headers = new SipHeaders({
        From: this.localParty,
        To: this.remoteParty,
        "Call-ID": this.callId,
        CSeq: `${cseqNum} ${m}`,
        "Max-Forwards": "70",
      });
      if (init?.headers) {
        const extra = new SipHeaders(init.headers);
        for (const [k, v] of extra) {
          headers.set(k, v);
        }
      }
      let targetUri = init?.uri || this.remoteTarget;
      if (this.routeSet.length > 0 && !headers.has("Route")) {
        const strict = this._strictRoute();
        const routes = strict
          ? [...this.routeSet.slice(1), `<${targetUri}>`]
          : this.routeSet;
        for (const route of routes) headers.append("Route", route);
        if (strict) targetUri = strict.uri;
      }
      return new SipRequest(m, targetUri, {
        headers,
        body: init?.body,
      });
    }

    async send(method, init = {}, sendOptions = {}) {
      const m = String(method || "").toUpperCase();
      const req = this.createRequest(m, init);
      // With a route set the first route decides both. The runtime reads it from
      // the Route header, except that a strict router is not listed there.
      const routed = this.routeSet.length > 0;
      const opts = {
        ...(sendOptions || {}),
        destination: sendOptions?.destination ??
          ((routed ? this._strictRoute()?.uri : this.destination) || undefined),
        transport: sendOptions?.transport ??
          ((routed ? undefined : this.transport) || undefined),
      };
      const res = await send(req, opts);
      const resCSeq = res.headers.get("CSeq");
      if (resCSeq) {
        const used = extractCSeqNumber(resCSeq);
        if (m !== "ACK" && used > this.localCSeq) {
          this.localCSeq = used;
        }
        if (m === "INVITE" && used > this.inviteCSeq) {
          this.inviteCSeq = used;
        }
      }
      return res;
    }

    ack(init = {}, sendOptions = {}) {
      return this.send("ACK", init, sendOptions);
    }

    bye(init = {}, sendOptions = {}) {
      return this.send("BYE", init, sendOptions);
    }
  }

  const sipModule = {
    SipHeaders,
    SipRequest,
    SipResponse,
    SipUri,
    SipDialog,
    send,
    parseDigestChallenge,
    buildDigestAuthHeader,
  };

  __celld.__sipModule = sipModule;
  __celld.SipHeaders = SipHeaders;
  __celld.SipRequest = SipRequest;
  __celld.SipResponse = SipResponse;
  __celld.SipUri = SipUri;
  __celld.SipDialog = SipDialog;
})();

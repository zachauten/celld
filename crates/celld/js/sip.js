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

  const TOKEN = /^[\w!%*+.`'~-]+$/;

  // The tag in a From or To value. Only what follows the brackets belongs to
  // the header.
  function headerTag(value) {
    const params = String(value ?? "").replace(/^[^]*>/, "");
    return /;\s*tag\s*=\s*([^;\s]+)/i.exec(params)?.[1];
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
      // Names the transaction in the whole fleet. `txId` means something only on
      // the node that received the request.
      this._handle = init.handle || undefined;
      // The way back to whoever sent this, for the `flow` option of send().
      this.flow = init.flow || undefined;
    }

    get body() {
      return this._bodyBytes;
    }

    get callId() {
      return this.headers.get("call-id");
    }

    // Our tag in the call: the one the peer sent back in To or, before that,
    // the one every response to this request gets.
    get toTag() {
      return headerTag(this.headers.get("to")) ?? this._toTag;
    }

    set toTag(tag) {
      if (headerTag(this.headers.get("to"))) {
        throw new TypeError("toTag is settled: the request is inside a call");
      }
      if (typeof tag !== "string" || !TOKEN.test(tag)) {
        throw new TypeError("toTag must be a SIP token");
      }
      this._toTag = tag;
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
      await __sip_respond(this._handle ?? "", JSON.stringify(raw), response._bodyBytes);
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
          if (this.status !== 100 && !headerTag(toVal)) {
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
      case 407: return "Proxy Authentication Required";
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

  // -------------------------------------------------------------------------
  // Digest authentication (RFC 3261 Section 22, RFC 7616, RFC 8760)
  // -------------------------------------------------------------------------

  // Strongest first. SHA-512-256 is missing because this runtime has no hash
  // for it: it is not SHA-512 cut short.
  const DIGEST_ALGORITHMS = ["SHA-256", "MD5"];
  const HASH_HEX_LENGTH = { "SHA-256": 64, MD5: 32 };
  const DEFAULT_NONCE_TTL_MS = 300_000;
  const MIN_SECRET_BYTES = 16;

  // Which hash an `algorithm` parameter means, or null when it is unsupported.
  // Without the parameter it is MD5.
  function digestAlgorithm(name) {
    const upper = String(name || "MD5").toUpperCase();
    const session = upper.endsWith("-SESS");
    const base = session ? upper.slice(0, -"-SESS".length) : upper;
    const hash = base === "SHA256" ? "SHA-256" : base;
    return DIGEST_ALGORITHMS.includes(hash) ? { hash, session } : null;
  }

  const toHex = (bytes) =>
    Array.from(new Uint8Array(bytes), (b) => b.toString(16).padStart(2, "0")).join("");

  async function hashHex(hash, input) {
    return toHex(await crypto.subtle.digest(hash, _encoder.encode(input)));
  }

  // Both are hexadecimal text. The comparison time does not depend on where
  // they differ.
  function sameHex(a, b) {
    const [left, right] = [_encoder.encode(a), _encoder.encode(b)];
    return left.length === right.length && crypto.subtle.timingSafeEqual(left, right);
  }

  const quote = (value) => `"${String(value).replace(/["\\]/g, "\\$&")}"`;

  // The challenges or credentials in one header value, in order. One value can
  // hold several, because their parameters are joined by the same comma
  // (RFC 9110 Section 11.3). `malformed` marks an entry that ended in something
  // unreadable or names a parameter twice.
  function parseAuthHeader(value) {
    const text = String(value);
    let at = 0;
    const take = (pattern) => {
      pattern.lastIndex = at;
      const match = pattern.exec(text);
      if (match) at = pattern.lastIndex;
      return match;
    };
    const entries = [];
    while (true) {
      take(/[\s,]+/y);
      if (at >= text.length) return entries;
      const entry = entries.at(-1);
      const param = take(
        /([!#$%&'*+.^_`|~\w-]+)\s*=\s*(?:"((?:[^"\\]|\\[^])*)"|([^\s,"]+))(?=[\s,]|$)/y,
      );
      if (param && entry) {
        const name = param[1].toLowerCase();
        if (Object.hasOwn(entry.params, name)) entry.malformed = true;
        entry.params[name] = param[2]?.replace(/\\([^])/g, "$1") ?? param[3];
        continue;
      }
      const scheme = !param && take(/([!#$%&'*+.^_`|~\w-]+)(?=[\s,]|$)/y);
      if (!scheme) {
        if (entry) entry.malformed = true;
        return entries;
      }
      entries.push({ scheme: scheme[1].toLowerCase(), params: {}, malformed: false });
      // Other schemes, such as Basic, may have one opaque value instead.
      take(/\s+[\w.~+/-]+=*\s*(?=,|$)/y);
    }
  }

  function parseDigestChallenge(headerVal) {
    if (!headerVal) return null;
    return parseAuthHeader(headerVal).find((c) => c.scheme === "digest")?.params ?? null;
  }

  // The strongest challenge that this side can answer. Null when there is no
  // digest challenge at all.
  function chooseChallenge(headerValues) {
    const offered = headerValues.flatMap(parseAuthHeader)
      .filter((c) => c.scheme === "digest" && c.params.realm && c.params.nonce)
      .map((c) => c.params);
    if (offered.length === 0) return null;
    const usable = offered.flatMap((params) => {
      const algorithm = digestAlgorithm(params.algorithm);
      const qop = params.qop?.split(",").map((q) => q.trim().toLowerCase());
      if (!algorithm || (qop && !qop.includes("auth"))) return [];
      const rank = 2 * DIGEST_ALGORITHMS.indexOf(algorithm.hash) + (qop ? 0 : 1);
      return [{ params, algorithm, useQop: Boolean(qop), rank }];
    });
    if (usable.length === 0) {
      const list = offered.map((p) => `${p.algorithm ?? "MD5"} with qop=${p.qop ?? "none"}`);
      throw new Error(
        `The server offers no digest challenge that celld supports (${list.join("; ")}). ` +
          `Supported: ${DIGEST_ALGORITHMS.join(", ")} with qop=auth or none.`,
      );
    }
    return usable.reduce((best, next) => next.rank < best.rank ? next : best);
  }

  async function computeDigestHa1({ username, realm, password, algorithm = "SHA-256" }) {
    const known = digestAlgorithm(algorithm);
    if (!known || known.session) {
      throw new TypeError(`Unsupported digest algorithm: ${algorithm}`);
    }
    return await hashHex(known.hash, `${username}:${realm}:${password}`);
  }

  // The `response` parameter. `nc` and `cnonce` are absent without qop.
  async function digestResponse({ hash, ha1, nonce, nc, cnonce, method, uri }) {
    const ha2 = await hashHex(hash, `${method}:${uri}`);
    const use = nc === undefined ? nonce : `${nonce}:${nc}:${cnonce}:auth`;
    return await hashHex(hash, `${ha1}:${use}:${ha2}`);
  }

  // `challengeHeader` is one header value, or all of them. `nc` and `cnonce` are
  // for a caller that uses a nonce again.
  async function buildDigestAuthHeader({
    challengeHeader, username, password, method, uri, nc = 1, cnonce = generateHex(8),
  }) {
    const values = Array.isArray(challengeHeader) ? challengeHeader : [challengeHeader];
    const choice = chooseChallenge(values.filter(Boolean));
    if (!choice) return null;
    const { params: { realm, nonce, algorithm, opaque }, useQop } = choice;
    const { hash, session } = choice.algorithm;
    const count = Number(nc).toString(16).padStart(8, "0");

    let ha1 = await hashHex(hash, `${username}:${realm}:${password}`);
    if (session) ha1 = await hashHex(hash, `${ha1}:${nonce}:${cnonce}`);
    const response = await digestResponse({
      hash, ha1, nonce, method, uri,
      ...(useQop ? { nc: count, cnonce } : {}),
    });

    const parts = [
      `username=${quote(username)}`,
      `realm=${quote(realm)}`,
      `nonce=${quote(nonce)}`,
      `uri=${quote(uri)}`,
      `response="${response}"`,
    ];
    if (algorithm) parts.push(`algorithm=${algorithm}`);
    if (opaque !== undefined) parts.push(`opaque=${quote(opaque)}`);
    if (useQop || session) parts.push(`cnonce=${quote(cnonce)}`);
    if (useQop) parts.push("qop=auth", `nc=${count}`);
    return `Digest ${parts.join(", ")}`;
  }

  // The address a request came from, without the port: a phone behind a NAT may
  // come back from another one.
  function sourceIp(request) {
    const remote = String(request.peer?.remoteAddress || request.remoteAddress || "");
    return remote.replace(/:\d+$/, "").replace(/^\[|\]$/g, "").toLowerCase()
      .replace(/^::ffff:(?=\d+\.)/, "");
  }

  // Whether the `uri` parameter names the target of the request. Parameters and
  // headers do not count, because clients disagree on whether to repeat them.
  function sameTarget(a, b) {
    if (a === b) return true;
    const [left, right] = [SipUri.parse(a), SipUri.parse(b)];
    return Boolean(left && right) &&
      left.scheme === right.scheme &&
      left.user === right.user &&
      left.host.toLowerCase() === right.host.toLowerCase() &&
      left.port === right.port;
  }

  function createDigestAuthenticator(options) {
    const {
      realm,
      secret,
      getHa1,
      algorithms = DIGEST_ALGORITHMS,
      nonceTtlMs = DEFAULT_NONCE_TTL_MS,
      replayStore,
      proxy = false,
    } = options ?? {};
    const need = (condition, what) => {
      if (!condition) throw new TypeError(`createDigestAuthenticator() needs ${what}`);
    };
    need(typeof realm === "string" && /^[^\x00-\x1f\x7f]+$/.test(realm), "a realm");
    const secretBytes = typeof secret === "string" ? _encoder.encode(secret) : secret;
    need(
      secretBytes instanceof Uint8Array && secretBytes.length >= MIN_SECRET_BYTES,
      `a secret of at least ${MIN_SECRET_BYTES} characters, the same on every node`,
    );
    need(typeof getHa1 === "function", "a getHa1({ username, realm, algorithm }) function");
    need(
      Array.isArray(algorithms) && algorithms.length > 0 &&
        algorithms.every((a) => DIGEST_ALGORITHMS.includes(a)),
      `algorithms from ${DIGEST_ALGORITHMS.join(" and ")}`,
    );
    need(nonceTtlMs > 0 && Number.isFinite(nonceTtlMs), "a positive nonceTtlMs");
    need(
      replayStore === undefined || typeof replayStore?.check === "function",
      "a replayStore with a check() function",
    );
    const [status, challengeName, credentialsName] = proxy
      ? [407, "Proxy-Authenticate", "Proxy-Authorization"]
      : [401, "WWW-Authenticate", "Authorization"];

    let key;
    async function sign(...parts) {
      key ??= await crypto.subtle.importKey(
        "raw", secretBytes, { name: "HMAC", hash: "SHA-256" }, false, ["sign"],
      );
      const text = _encoder.encode(JSON.stringify(["celld-sip-nonce", realm, ...parts]));
      return toHex(await crypto.subtle.sign("HMAC", key, text));
    }

    async function challenge(request, stale = false) {
      const [stamp, random] = [Date.now().toString(16), generateHex(8)];
      const nonce = `${stamp}.${random}.${await sign(stamp, random, sourceIp(request))}`;
      const response = request.createResponse(status, {
        headers: {
          [challengeName]: algorithms.map((algorithm) =>
            `Digest realm=${quote(realm)}, nonce="${nonce}", algorithm=${algorithm}, ` +
            `qop="auth"${stale ? ", stale=true" : ""}`
          ),
        },
      });
      return { ok: false, response };
    }

    // When a nonce of ours for this source runs out, or null for any other.
    async function nonceExpiry(nonce, request) {
      const parts = /^([0-9a-f]{1,12})\.([0-9a-f]{16})\.([0-9a-f]{64})$/.exec(nonce);
      if (!parts) return null;
      const [, stamp, random, mac] = parts;
      const ours = sameHex(mac, await sign(stamp, random, sourceIp(request)));
      return ours ? parseInt(stamp, 16) + nonceTtlMs : null;
    }

    // The credentials for our realm, if they have all that a check needs.
    function credentials(request) {
      const entry = request.headers.getAll(credentialsName).flatMap(parseAuthHeader)
        .find((c) => c.scheme === "digest" && c.params.realm === realm);
      if (!entry || entry.malformed) return null;
      const { params } = entry;
      const algorithm = digestAlgorithm(params.algorithm);
      const fits = params.username && params.nonce && params.cnonce &&
        algorithm && !algorithm.session && algorithms.includes(algorithm.hash) &&
        params.qop?.toLowerCase() === "auth" &&
        params.userhash?.toLowerCase() !== "true" &&
        /^[0-9a-f]{8}$/i.test(params.nc) && parseInt(params.nc, 16) > 0 &&
        /^[0-9a-f]+$/i.test(params.response) &&
        params.response.length === HASH_HEX_LENGTH[algorithm.hash] &&
        sameTarget(params.uri, request.uri);
      return fits ? { ...params, hash: algorithm.hash } : null;
    }

    async function passwordIsRight(request, given) {
      const { username, hash } = given;
      const found = await getHa1({ username, realm, algorithm: hash });
      const known = typeof found === "string" && /^[0-9a-f]+$/i.test(found) &&
        found.length === HASH_HEX_LENGTH[hash];
      if (!known && found != null) {
        console.error(`getHa1() did not return a ${hash} HA1 in hexadecimal for a known user`);
      }
      // An unknown user costs the same work, and then fails whatever it sent.
      const ha1 = known ? found.toLowerCase() : "0".repeat(HASH_HEX_LENGTH[hash]);
      const expected = await digestResponse({ ...given, ha1, method: request.method });
      return sameHex(expected, given.response.toLowerCase()) && known;
    }

    return {
      async verify(request, { allowTrusted = false } = {}) {
        if (!(request instanceof SipRequest)) {
          throw new TypeError("verify() expects a SipRequest instance");
        }
        // These cannot be challenged (RFC 3261 Section 22.1), and nobody sent a
        // synthetic one.
        if (request.synthetic || request.method === "ACK" || request.method === "CANCEL") {
          return { ok: true, via: "exempt" };
        }
        if (allowTrusted && request.peer?.trusted === true) {
          return { ok: true, via: "trusted" };
        }
        const given = credentials(request);
        const expiresAt = given && await nonceExpiry(given.nonce, request);
        if (!expiresAt) return await challenge(request);
        if (expiresAt <= Date.now()) return await challenge(request, true);

        const report = (passed) =>
          __sip_auth_result(request.txId, request._handle ?? "", request.peer?.remoteAddress ?? "", passed);
        if (!await passwordIsRight(request, given)) {
          report(false);
          return await challenge(request);
        }
        const { username, nonce } = given;
        const use = { nonce, nc: parseInt(given.nc, 16), username, expiresAt };
        if (replayStore && !await replayStore.check(use)) {
          return await challenge(request, true);
        }
        report(true);
        return { ok: true, via: "digest", username };
      },
    };
  }

  // A `replayStore` in the SQL storage of a Durable Object. A nonce is forgotten
  // when it expires. A user who fills their share gets no new nonces until then,
  // because forgetting one that is still good would allow a replay.
  function createNonceCounter(storage, { maxPerUser = 1_000 } = {}) {
    const sql = storage?.sql;
    if (typeof sql?.exec !== "function") {
      throw new TypeError("createNonceCounter() needs the ctx.storage of a Durable Object");
    }
    sql.exec(`
      CREATE TABLE IF NOT EXISTS sip_nonce_counts (
        nonce TEXT PRIMARY KEY,
        username TEXT NOT NULL,
        count INTEGER NOT NULL,
        expires_at INTEGER NOT NULL
      );
      CREATE INDEX IF NOT EXISTS sip_nonce_counts_expiry ON sip_nonce_counts (expires_at);
      CREATE INDEX IF NOT EXISTS sip_nonce_counts_user ON sip_nonce_counts (username);
    `);
    return {
      // No await between the statements, so no other check comes between them.
      async check({ nonce, nc, username, expiresAt }) {
        const now = Date.now();
        if (!(expiresAt > now)) return false;
        sql.exec("DELETE FROM sip_nonce_counts WHERE expires_at <= ?", now);
        const [seen] = sql.exec(
          "SELECT count FROM sip_nonce_counts WHERE nonce = ?", nonce,
        ).toArray();
        if (seen) {
          if (nc <= seen.count) return false;
          sql.exec("UPDATE sip_nonce_counts SET count = ? WHERE nonce = ?", nc, nonce);
          return true;
        }
        const { used } = sql.exec(
          "SELECT COUNT(*) AS used FROM sip_nonce_counts WHERE username = ?", username,
        ).one();
        if (used >= maxPerUser) return false;
        sql.exec(
          "INSERT INTO sip_nonce_counts VALUES (?, ?, ?, ?)", nonce, username, nc, expiresAt,
        );
        return true;
      },
    };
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

  /** The `code` of the error when a phone cannot be reached over its `flow`. */
  const FLOW_CLOSED = "SIP_FLOW_CLOSED";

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
        options.flow ?? null,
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
      if (error?.message?.includes("the SIP flow is closed")) error.code = FLOW_CLOSED;
      throw error;
    } finally {
      signal?.removeEventListener("abort", cancel);
      // On any other way out, nobody is left to take the call.
      if (!finished) cancel();
      __sip_send_finish(id);
    }
  }

  /** The request with every header that RFC 3261 Section 8.1.1 asks for. */
  function withMandatoryHeaders(request) {
    const defaults = {
      From: () => `<sip:anonymous@anonymous.invalid>;tag=${SipDialog.generateTag()}`,
      To: () => `<${request.uri}>`,
      "Call-ID": () => crypto.randomUUID(),
      CSeq: () => `1 ${request.method}`,
      "Max-Forwards": () => "70",
    };
    const missing = Object.keys(defaults).filter((name) => !request.headers.has(name));
    if (missing.length === 0) return request;
    // A copy, because sending the same object again starts another call.
    const headers = new SipHeaders(request.headers);
    for (const name of missing) headers.set(name, defaults[name]());
    return new SipRequest(request.method, request.uri, {
      headers,
      body: request._bodyBytes,
      transport: request.transport,
      remoteAddress: request.remoteAddress,
    });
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
    if (options.flow !== undefined) {
      if (typeof options.flow !== "string" || !options.flow) {
        throw new TypeError("flow must be the `flow` of a SipRequest");
      }
      if (options.destination || options.transport) {
        throw new TypeError("flow cannot be combined with destination or transport");
      }
    }
    request = withMandatoryHeaders(request);
    const started = Date.now();
    const res = await _sendOnce(request, options, ringTimeoutMs);
    const auth = options.auth;
    const username = auth?.username ?? auth?.user;
    const password = auth?.password;
    if ((res.status === 401 || res.status === 407) && username && password) {
      const challengeHeader = res.headers.getAll(
        res.status === 401 ? "WWW-Authenticate" : "Proxy-Authenticate",
      );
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
      // The connection or NAT mapping of a phone. Its Contact often names an
      // address that only the phone can reach.
      this.flow = state.flow ? String(state.flow) : undefined;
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
        flow: request.flow,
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
      // The whole URI, because it can name the transport too.
      const destination = sendOptions?.destination || remoteTarget;
      const inviteCSeq = extractCSeqNumber(
        response.headers.get("CSeq") || inviteRequest.headers.get("CSeq"),
      );
      return new SipDialog({
        callId:
          inviteRequest.headers.get("Call-ID") ||
          response.headers.get("Call-ID") ||
          "",
        localParty: inviteRequest.headers.get("From") || response.headers.get("From") || "",
        remoteParty: response.headers.get("To") || inviteRequest.headers.get("To") || "",
        remoteTarget,
        destination,
        // A call that began over TLS does not go on without it. What else a flow was
        // is for the day that it is gone. Otherwise the Contact decides.
        transport: sendOptions?.transport ||
          (sendOptions?.flow || response.peer?.transport === "tls"
            ? response.peer?.transport
            : undefined),
        localCSeq: inviteCSeq,
        inviteCSeq,
        contactHost: "",
        // The caller sees the recorded route in reverse (RFC 3261 Section 12.1.2).
        routeSet: response.headers.getAll("Record-Route").reverse(),
        flow: sendOptions?.flow,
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
        flow: this.flow,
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

    // Where the peer is once its flow has closed. Its end of a connection was a
    // port for that connection only, so then it is at its Contact.
    _withoutFlow() {
      if (this.transport !== "tcp" && this.transport !== "tls") {
        return {
          destination: this.destination || undefined,
          transport: this.transport || undefined,
        };
      }
      // In brackets, so that its parameters are its own and not those of a header.
      const contact = SipUri.parse(`<${this.remoteTarget}>`);
      const named = contact?.scheme === "sips" || contact?.uriParams.transport;
      return {
        destination: undefined,
        transport: this.transport === "tcp" && named ? undefined : this.transport,
      };
    }

    async send(method, init = {}, sendOptions = {}) {
      const m = String(method || "").toUpperCase();
      const req = this.createRequest(m, init);
      // With a route set the first route decides both. The runtime reads it from
      // the Route header, except that a strict router is not listed there.
      const routed = this.routeSet.length > 0;
      const direct = {
        ...(sendOptions || {}),
        destination: sendOptions?.destination ??
          ((routed ? this._strictRoute()?.uri : this.destination) || undefined),
        transport: sendOptions?.transport ??
          ((routed && this.transport !== "tls" ? undefined : this.transport) || undefined),
      };
      // The application and a proxy on the path both say where to send, and they win.
      const flow = routed || sendOptions?.destination || sendOptions?.transport
        ? undefined
        : sendOptions?.flow ?? this.flow;
      let res;
      try {
        res = await send(req, flow
          ? { ...(sendOptions || {}), destination: undefined, transport: undefined, flow }
          : { ...direct, flow: undefined });
      } catch (error) {
        // The request did not go out. A peer with an address of its own, such as a
        // carrier that opens a connection for each call, is still there.
        if (error?.code !== FLOW_CLOSED) throw error;
        res = await send(req, {
          ...(sendOptions || {}),
          ...this._withoutFlow(),
          flow: undefined,
        });
      }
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
    computeDigestHa1,
    createDigestAuthenticator,
    createNonceCounter,
  };

  __celld.__sipModule = sipModule;
  __celld.SipHeaders = SipHeaders;
  __celld.SipRequest = SipRequest;
  __celld.SipResponse = SipResponse;
  __celld.SipUri = SipUri;
  __celld.SipDialog = SipDialog;
})();

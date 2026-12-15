// Copyright 2026 Deno Land Inc. Apache-2.0 license.
"use strict";

(() => {
  if (__celld.__mediaModule) return;

  function formatRemote(remote) {
    if (remote === undefined || remote === null) return undefined;
    if (typeof remote === "string") return remote;
    if (typeof remote === "object") {
      const host = String(remote.hostname ?? "");
      const port = Number(remote.port);
      if (!host || !Number.isInteger(port) || port <= 0 || port > 65535) {
        throw new TypeError("Invalid media remote address object.");
      }
      return host.includes(":") && !host.startsWith("[")
        ? `[${host}]:${port}`
        : `${host}:${port}`;
    }
    throw new TypeError("Media remote address must be a string or { hostname, port }.");
  }

  function bytesToBase64(bytes) {
    let bin = "";
    for (let i = 0; i < bytes.length; i++) {
      bin += String.fromCharCode(bytes[i]);
    }
    return btoa(bin);
  }

  function normalizeSrtpKey(key) {
    if (key === undefined || key === null) return undefined;
    if (typeof key === "string") return key;
    if (key instanceof ArrayBuffer) {
      return bytesToBase64(new Uint8Array(key));
    }
    if (ArrayBuffer.isView(key)) {
      return bytesToBase64(new Uint8Array(key.buffer, key.byteOffset, key.byteLength));
    }
    throw new TypeError("SRTP key must be a base64 string, ArrayBuffer, or ArrayBufferView.");
  }

  function normalizeSrtp(srtp) {
    if (srtp === undefined || srtp === null) return undefined;
    if (typeof srtp === "string") return { mode: srtp };
    if (typeof srtp === "object") {
      return {
        mode: srtp.mode,
        suite: srtp.suite,
        localKey: normalizeSrtpKey(srtp.localKey),
        remoteKey: normalizeSrtpKey(srtp.remoteKey),
      };
    }
    throw new TypeError("Invalid srtp option.");
  }

  function normalizeOptions(options = {}) {
    if (options === null || typeof options !== "object") {
      throw new TypeError("createMediaSession options must be an object.");
    }
    const out = { ...options };
    if (options.remote !== undefined) {
      out.remote = formatRemote(options.remote);
    }
    if (options.srtp !== undefined) {
      out.srtp = normalizeSrtp(options.srtp);
    }
    if (options.dtmfPayloadType === null) {
      out.dtmfPayloadType = -1;
    }
    return out;
  }

  function normalizeUpdatePatch(patch = {}) {
    if (patch === null || typeof patch !== "object") {
      throw new TypeError("update() patch must be an object.");
    }
    const out = { ...patch };
    if (patch.remote !== undefined) {
      out.remote = formatRemote(patch.remote);
    }
    if (patch.srtp !== undefined) {
      out.srtp = normalizeSrtp(patch.srtp);
    }
    return out;
  }

  function validateBufferSource(chunk) {
    if (chunk instanceof ArrayBuffer || ArrayBuffer.isView(chunk)) {
      return;
    }
    throw new TypeError(
      "MediaSession writable stream only accepts ArrayBuffer or ArrayBufferView chunks.",
    );
  }

  function snapshotBufferSource(chunk) {
    if (chunk instanceof ArrayBuffer) {
      const copy = new Uint8Array(chunk.byteLength);
      copy.set(new Uint8Array(chunk));
      return copy;
    }
    if (ArrayBuffer.isView(chunk)) {
      const copy = new Uint8Array(chunk.byteLength);
      copy.set(new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength));
      return copy;
    }
    throw new TypeError(
      "MediaSession writable stream only accepts ArrayBuffer or ArrayBufferView chunks.",
    );
  }

  class MediaSession extends EventTarget {
    constructor(meta) {
      super();
      this._id = meta.id;
      this._closing = false;
      this._isClosed = false;
      this._applyMeta(meta);

      let resolveClosed;
      this._closed = new Promise((resolve) => {
        resolveClosed = resolve;
      });
      this._resolveClosed = resolveClosed;

      const session = this;
      this._readable = new ReadableStream(
        {
          async pull(controller) {
            if (session._isClosed) {
              controller.close();
              return;
            }
            const frame = await __media_read(session._id);
            if (!(frame instanceof ArrayBuffer)) {
              controller.close();
              return;
            }
            controller.enqueue(frame);
          },
          cancel() {},
        },
        { highWaterMark: 0 },
      );

      const snapshots = [];
      let inFlight = false;
      this._writable = new WritableStream(
        {
          write(_chunk) {
            const bytes = snapshots.shift();
            if (!bytes) {
              throw new TypeError("MediaSession writable stream was aborted.");
            }
            if (session._isClosed) {
              throw new TypeError("MediaSession is closed.");
            }
            inFlight = true;
            const res = __media_write(session._id, bytes);
            if (res && typeof res.then === "function") {
              return res.then(
                () => {
                  inFlight = false;
                },
                (err) => {
                  inFlight = false;
                  throw err;
                },
              );
            }
            queueMicrotask(() => {
              inFlight = false;
            });
            return undefined;
          },
          close() {
            snapshots.length = 0;
            inFlight = false;
          },
          abort() {
            snapshots.length = 0;
            inFlight = false;
          },
        },
        {
          highWaterMark: 1,
          size(chunk) {
            if (!inFlight && snapshots.length === 0) {
              validateBufferSource(chunk);
              snapshots.push(chunk);
            } else {
              snapshots.push(snapshotBufferSource(chunk));
            }
            return 1;
          },
        },
      );

      this._pumpEvents();
    }

    _applyMeta(meta) {
      this._localAddress = meta.localAddress;
      this._localIp = meta.localIp;
      this._localPort = meta.localPort;
      this._rtcpPort = meta.rtcpPort;
      this._remoteAddress = meta.remoteAddress ?? null;
      this._codec = meta.codec;
      this._format = meta.format;
      this._sampleRate = meta.sampleRate;
      this._ptimeMs = meta.ptimeMs;
      this._readFrameMs = meta.readFrameMs ?? meta.ptimeMs;
      this._direction = meta.direction;
      this._srtpActive = !!meta.srtpActive;
      this._rtcpMux = !!meta.rtcpMux;
      this._dtmfPayloadType = meta.dtmfPayloadType ?? null;
    }

    async _pumpEvents() {
      try {
        while (!this._isClosed) {
          const raw = await __media_next_event(this._id);
          if (!raw) {
            this._markClosed("local");
            break;
          }
          const data = JSON.parse(raw);
          const ev = new Event(data.type);
          if (ev._trust) ev._trust();
          for (const [k, v] of Object.entries(data)) {
            if (k !== "type") ev[k] = v;
          }
          if (data.type === "remotechange" && data.remoteAddress) {
            this._remoteAddress = data.remoteAddress;
          }
          this.dispatchEvent(ev);
          if (data.type === "close") {
            this._markClosed(data.reason || "local");
            break;
          }
        }
      } catch {
        this._markClosed("local");
      }
    }

    _markClosed(_reason) {
      if (this._isClosed) return;
      this._isClosed = true;
      this._resolveClosed(undefined);
    }

    get id() { return this._id; }
    get localAddress() { return this._localAddress; }
    get localIp() { return this._localIp; }
    get localPort() { return this._localPort; }
    get rtcpPort() { return this._rtcpPort; }
    get remoteAddress() { return this._remoteAddress; }
    get codec() { return this._codec; }
    get format() { return this._format; }
    get sampleRate() { return this._sampleRate; }
    get ptimeMs() { return this._ptimeMs; }
    get readFrameMs() { return this._readFrameMs; }
    get direction() { return this._direction; }
    get srtpActive() { return this._srtpActive; }
    get rtcpMux() { return this._rtcpMux; }
    get dtmfPayloadType() { return this._dtmfPayloadType; }
    get closed() { return this._closed; }
    get readable() { return this._readable; }
    get writable() { return this._writable; }

    createOffer(options = {}) {
      return __media_create_offer(this._id, JSON.stringify(options || {}));
    }

    async acceptOffer(offerSdp) {
      const res = JSON.parse(await __media_accept_offer(this._id, String(offerSdp)));
      this._applyMeta(res.meta);
      return res.answerSdp;
    }

    async applyAnswer(answerSdp) {
      const meta = JSON.parse(await __media_apply_answer(this._id, String(answerSdp)));
      this._applyMeta(meta);
    }

    async update(patch) {
      const meta = JSON.parse(
        await __media_update(this._id, JSON.stringify(normalizeUpdatePatch(patch))),
      );
      this._applyMeta(meta);
    }

    setMuted(muted) {
      __media_set_muted(this._id, !!muted);
    }

    async setDirection(direction) {
      const meta = JSON.parse(await __media_set_direction(this._id, String(direction)));
      this._applyMeta(meta);
    }

    clearOutput() {
      __media_clear_output(this._id);
    }

    async sendDtmf(digits, options = {}) {
      await __media_send_dtmf(this._id, String(digits), JSON.stringify(options || {}));
    }

    async getStats() {
      return JSON.parse(await __media_stats(this._id));
    }

    async close() {
      if (this._closing || this._isClosed) return this._closed;
      this._closing = true;
      await __media_close(this._id);
      this._markClosed("local");
      return this._closed;
    }
  }

  class MediaBridge {
    constructor(info, sessionA, sessionB) {
      this._id = info.id;
      this._mode = info.mode;
      this._direction = info.direction;
      this._sessionA = sessionA;
      this._sessionB = sessionB;
      this._isClosed = false;
      let resolveClosed;
      this._closed = new Promise((resolve) => {
        resolveClosed = resolve;
      });
      this._resolveClosed = resolveClosed;

      const onLegClose = () => {
        this._isClosed = true;
        this._resolveClosed(undefined);
      };
      sessionA.closed.then(onLegClose);
      sessionB.closed.then(onLegClose);
    }

    get id() { return this._id; }
    get mode() { return this._mode; }
    get direction() { return this._direction; }
    get closed() { return this._closed; }

    async getStats() {
      return JSON.parse(await __media_bridge_stats(this._id));
    }

    async close() {
      if (this._isClosed) return this._closed;
      this._isClosed = true;
      await __media_bridge_close(this._id);
      this._resolveClosed(undefined);
      return this._closed;
    }
  }

  async function createMediaSession(options = {}) {
    const normalized = normalizeOptions(options);
    const meta = JSON.parse(await __media_create(JSON.stringify(normalized)));
    return new MediaSession(meta);
  }

  async function bridge(sessionA, sessionB, options = {}) {
    if (!(sessionA instanceof MediaSession) || !(sessionB instanceof MediaSession)) {
      throw new TypeError("bridge() requires two MediaSession instances.");
    }
    const info = JSON.parse(
      await __media_bridge_create(sessionA.id, sessionB.id, JSON.stringify(options || {})),
    );
    return new MediaBridge(info, sessionA, sessionB);
  }

  function parseSdp(sdp) {
    return JSON.parse(__media_parse_sdp(String(sdp)));
  }

  const mediaModule = {
    MediaSession,
    MediaBridge,
    createMediaSession,
    bridge,
    parseSdp,
  };

  __celld.__mediaModule = mediaModule;
  __celld.MediaSession = MediaSession;
  __celld.MediaBridge = MediaBridge;
})();

// node:dgram and cloudflare:node connectHandler for celld.
// Ported from Workerd's `src/node/internal/internal_dgram.ts`,
// `src/cloudflare/internal/http.ts`, and `src/cloudflare/node.ts` (Apache-2.0).
(() => {
  "use strict";
  if (__celld.__dgramModule) return;

  const { Buffer } = globalThis;
  const EE = process.getBuiltinModule("node:events");
  const EventEmitter = EE.EventEmitter || EE;
  const nextTick = process.nextTick;

  // -- Node-style error helpers ----------------------------------------------

  const makeNodeError = (Base, code, message) => {
    const err = new Base(message);
    err.code = code;
    return err;
  };

  const makeSysError = (code, syscall, address, port) => {
    const target = port !== undefined ? `${address}:${port}` : String(address);
    const err = new Error(`${syscall} ${code} ${target}`);
    err.code = code;
    err.errno = code;
    err.syscall = syscall;
    if (address !== undefined) err.address = address;
    if (port !== undefined) err.port = port;
    return err;
  };

  const EADDRINUSE = (address, port) =>
    makeSysError("EADDRINUSE", "bind", address, port);
  const EADDRNOTAVAIL = (address, port) =>
    makeSysError("EADDRNOTAVAIL", "bind", address, port);
  const EBADF = (syscall) => {
    const err = new Error(`${syscall} EBADF`);
    err.code = "EBADF";
    err.errno = "EBADF";
    err.syscall = syscall;
    return err;
  };
  const EHOSTUNREACH = (address, port) =>
    makeSysError("EHOSTUNREACH", "send", address, port);

  const ERR_BUFFER_OUT_OF_BOUNDS = (name) =>
    makeNodeError(
      RangeError,
      "ERR_BUFFER_OUT_OF_BOUNDS",
      `"${name}" is outside of buffer bounds`,
    );
  const ERR_FEATURE_UNAVAILABLE_ON_PLATFORM = (feature) =>
    makeNodeError(
      Error,
      "ERR_FEATURE_UNAVAILABLE_ON_PLATFORM",
      `The feature ${feature} is unavailable on the current platform`,
    );
  const ERR_INVALID_ARG_TYPE = (name, expected, actual) =>
    makeNodeError(
      TypeError,
      "ERR_INVALID_ARG_TYPE",
      `The "${name}" argument must be of type ${
        Array.isArray(expected) ? expected.join(" or ") : expected
      }. Received ${actual === null ? "null" : typeof actual}`,
    );
  const ERR_OUT_OF_RANGE = (name, range, actual) =>
    makeNodeError(
      RangeError,
      "ERR_OUT_OF_RANGE",
      `The value of "${name}" is out of range. It must be ${range}. Received ${actual}`,
    );
  const ERR_MISSING_ARGS = (name) =>
    makeNodeError(
      TypeError,
      "ERR_MISSING_ARGS",
      `The "${name}" argument must be specified`,
    );
  const ERR_SOCKET_ALREADY_BOUND = () =>
    makeNodeError(Error, "ERR_SOCKET_ALREADY_BOUND", "Socket is already bound");
  const ERR_SOCKET_BAD_BUFFER_SIZE = () =>
    makeNodeError(
      TypeError,
      "ERR_SOCKET_BAD_BUFFER_SIZE",
      "Buffer size must be a positive integer",
    );
  const ERR_SOCKET_BAD_PORT = (name, port, allowZero) =>
    makeNodeError(
      RangeError,
      "ERR_SOCKET_BAD_PORT",
      `${name} should be ${allowZero ? ">= 0" : "> 0"} and < 65536. Received ${String(port)}.`,
    );
  const ERR_SOCKET_BAD_TYPE = () =>
    makeNodeError(
      TypeError,
      "ERR_SOCKET_BAD_TYPE",
      "Bad socket type specified. Valid types are: udp4, udp6",
    );
  const ERR_SOCKET_DGRAM_IS_CONNECTED = () =>
    makeNodeError(
      Error,
      "ERR_SOCKET_DGRAM_IS_CONNECTED",
      "Already connected",
    );
  const ERR_SOCKET_DGRAM_NOT_CONNECTED = () =>
    makeNodeError(
      Error,
      "ERR_SOCKET_DGRAM_NOT_CONNECTED",
      "Not connected",
    );
  const ERR_SOCKET_DGRAM_NOT_RUNNING = () =>
    makeNodeError(
      Error,
      "ERR_SOCKET_DGRAM_NOT_RUNNING",
      "Not running",
    );

  // -- Validators & IP helpers -----------------------------------------------

  const validateString = (value, name) => {
    if (typeof value !== "string") {
      throw ERR_INVALID_ARG_TYPE(name, "string", value);
    }
  };

  const validateNumber = (value, name, min, max) => {
    if (typeof value !== "number") {
      throw ERR_INVALID_ARG_TYPE(name, "number", value);
    }
    if (
      Number.isNaN(value) ||
      (min !== undefined && value < min) ||
      (max !== undefined && value > max)
    ) {
      throw ERR_OUT_OF_RANGE(
        name,
        min !== undefined && max !== undefined
          ? `>= ${min} && <= ${max}`
          : "a valid number",
        value,
      );
    }
  };

  const validatePort = (port, name = "Port", allowZero = true) => {
    if (
      (typeof port !== "number" && typeof port !== "string") ||
      (typeof port === "string" && port.trim().length === 0)
    ) {
      throw ERR_SOCKET_BAD_PORT(name, port, allowZero);
    }
    const n = +port;
    if (
      !Number.isInteger(n) ||
      n < (allowZero ? 0 : 1) ||
      n > 65535
    ) {
      throw ERR_SOCKET_BAD_PORT(name, port, allowZero);
    }
    return n;
  };

  const validateAbortSignal = (signal, name) => {
    if (signal !== undefined && !(signal instanceof AbortSignal)) {
      throw ERR_INVALID_ARG_TYPE(name, "AbortSignal", signal);
    }
  };

  const isIPv4 = (s) => {
    if (typeof s !== "string") return false;
    const parts = s.split(".");
    if (parts.length !== 4) return false;
    for (const part of parts) {
      if (!/^(0|[1-9]\d{0,2})$/.test(part)) return false;
      const n = Number(part);
      if (n < 0 || n > 255) return false;
    }
    return true;
  };

  const isIP = (s) => {
    if (typeof s !== "string" || s.length === 0) return 0;
    if (isIPv4(s)) return 4;
    if (s.includes(":")) return 6;
    return 0;
  };

  const stripMappedV4 = (address) => {
    const lower = address.toLowerCase();
    if (lower.startsWith("::ffff:") && isIPv4(lower.slice(7))) {
      return lower.slice(7);
    }
    return undefined;
  };

  const parseAuthority = (authority) => {
    if (typeof authority !== "string" || authority.length === 0) return null;
    if (authority.startsWith("[")) {
      const close = authority.indexOf("]:");
      if (close === -1) return null;
      const address = authority.slice(1, close);
      const port = Number(authority.slice(close + 2));
      if (!Number.isInteger(port) || port < 0 || port > 65535) return null;
      return { address, port };
    }
    const colon = authority.lastIndexOf(":");
    if (colon === -1) return null;
    const address = authority.slice(0, colon);
    const port = Number(authority.slice(colon + 1));
    if (!Number.isInteger(port) || port < 0 || port > 65535) return null;
    return { address, port };
  };

  // -- PortTable -------------------------------------------------------------

  const EPHEMERAL_START = 49152;
  const EPHEMERAL_END = 65535;
  const GATEWAY_ADDRESS = "240.1.255.254";

  class PortTable {
    #entries = new Map();
    #nextEphemeral = EPHEMERAL_START;

    declare(port) {
      if (!this.#entries.has(port)) {
        this.#entries.set(port, {
          refs: 0,
          reusePort: false,
          declared: true,
          handlers: [],
        });
      } else {
        this.#entries.get(port).declared = true;
      }
    }

    hasDeclared() {
      for (const entry of this.#entries.values()) {
        if (entry.declared) return true;
      }
      return false;
    }

    isDeclared(port) {
      return this.#entries.get(port)?.declared === true;
    }

    unclaimedDeclared() {
      for (const [port, entry] of this.#entries) {
        if (entry.declared && entry.refs === 0) return port;
      }
      return 0;
    }

    ephemeral() {
      const span = EPHEMERAL_END - EPHEMERAL_START + 1;
      for (let i = 0; i < span; i++) {
        const candidate =
          EPHEMERAL_START + ((this.#nextEphemeral - EPHEMERAL_START + i) % span);
        const entry = this.#entries.get(candidate);
        if (entry === undefined || entry.refs === 0) {
          this.#nextEphemeral =
            EPHEMERAL_START + ((candidate - EPHEMERAL_START + 1) % span);
          return candidate;
        }
      }
      return 0;
    }

    tryBind(port, reusePort = false) {
      const entry = this.#entries.get(port);
      if (entry === undefined) {
        this.#entries.set(port, {
          refs: 1,
          reusePort,
          declared: false,
          handlers: [],
        });
      } else if (entry.refs === 0) {
        entry.refs = 1;
        entry.reusePort = reusePort;
      } else if (entry.reusePort && reusePort) {
        entry.refs++;
      } else {
        return false;
      }
      return true;
    }

    release(port) {
      const entry = this.#entries.get(port);
      if (entry !== undefined && --entry.refs === 0) {
        if (entry.declared) {
          entry.handlers = [];
        } else {
          this.#entries.delete(port);
        }
      }
    }

    setHandler(port, handler) {
      this.#entries.get(port)?.handlers.push(handler);
    }

    clearHandler(port, handler) {
      const entry = this.#entries.get(port);
      if (entry === undefined) return;
      const i = entry.handlers.indexOf(handler);
      if (i !== -1) entry.handlers.splice(i, 1);
    }

    getHandler(port) {
      const entry = this.#entries.get(port);
      if (entry === undefined || entry.handlers.length === 0) return undefined;
      const handler = entry.handlers.shift();
      entry.handlers.push(handler);
      return handler;
    }
  }

  const tcpPorts = new PortTable();
  const udpPorts = new PortTable();

  const syncDeclaredListeners = () => {
    const list = __celld.__cell?.inboundListeners ?? __celld.__inboundListeners;
    if (Array.isArray(list)) {
      for (const listener of list) {
        if (listener && typeof listener.port === "number") {
          if (listener.protocol === "tcp") {
            tcpPorts.declare(listener.port);
          } else if (listener.protocol === "udp") {
            udpPorts.declare(listener.port);
          }
        }
      }
    }
  };
  syncDeclaredListeners();

  // -- dgram.Socket ----------------------------------------------------------

  const DEFAULT_IPV4_ADDR = "0.0.0.0";
  const DEFAULT_IPV6_ADDR = "::";

  const flowKey = (address, port) => {
    const v4 = stripMappedV4(address);
    return `${v4 ?? address.toLowerCase()}:${port}`;
  };

  const sliceBuffer = (buffer, offset, length) => {
    if (typeof buffer === "string") {
      buffer = Buffer.from(buffer);
    } else if (!ArrayBuffer.isView(buffer)) {
      throw ERR_INVALID_ARG_TYPE(
        "buffer",
        ["Buffer", "TypedArray", "DataView", "string"],
        buffer,
      );
    }
    offset = offset >>> 0;
    length = length >>> 0;
    if (offset > buffer.byteLength) {
      throw ERR_BUFFER_OUT_OF_BOUNDS("offset");
    }
    if (length > buffer.byteLength - offset) {
      throw ERR_BUFFER_OUT_OF_BOUNDS("length");
    }
    return new Uint8Array(buffer.buffer, buffer.byteOffset + offset, length);
  };

  const fixBufferList = (list) => {
    const newlist = new Array(list.length);
    for (let i = 0, l = list.length; i < l; i++) {
      const buf = list[i];
      if (typeof buf === "string") {
        newlist[i] = Buffer.from(buf);
      } else if (!ArrayBuffer.isView(buf)) {
        return null;
      } else {
        newlist[i] = new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
      }
    }
    return newlist;
  };

  const toBuffer = (list) => {
    if (list.length === 1) {
      const [only] = list;
      return Buffer.from(only.buffer, only.byteOffset, only.byteLength);
    }
    return Buffer.concat(list);
  };

  class Socket extends EventEmitter {
    #address = null;
    #remote = null;
    #closed = false;
    #reuse = false;
    #recvBufferSize = 0;
    #sendBufferSize = 0;
    #flows = new Map();
    #handler = {
      connect: (socket) => this.#onFlow(socket),
    };

    constructor(type, listener) {
      super();
      let options;
      if (type !== null && typeof type === "object") {
        options = type;
        type = options.type;
      }
      if (type !== "udp4" && type !== "udp6") {
        throw ERR_SOCKET_BAD_TYPE();
      }
      this.type = type;
      this.#reuse = Boolean(options?.reuseAddr) || Boolean(options?.reusePort);

      if (options?.recvBufferSize !== undefined) {
        this.setRecvBufferSize(options.recvBufferSize);
      }
      if (options?.sendBufferSize !== undefined) {
        this.setSendBufferSize(options.sendBufferSize);
      }
      if (options?.signal !== undefined) {
        const { signal } = options;
        validateAbortSignal(signal, "options.signal");
        const onAborted = () => {
          if (!this.#closed) this.close();
        };
        if (signal.aborted) {
          onAborted();
        } else {
          signal.addEventListener("abort", onAborted, { once: true });
          this.once("close", () => {
            signal.removeEventListener("abort", onAborted);
          });
        }
      }

      if (typeof listener === "function") {
        this.on("message", listener);
      }
    }

    #healthCheck() {
      if (this.#closed) {
        throw ERR_SOCKET_DGRAM_NOT_RUNNING();
      }
    }

    #loopback() {
      return this.type === "udp4" ? "127.0.0.1" : "::1";
    }

    #bind(port, address, implicit) {
      syncDeclaredListeners();
      if (address === "localhost") address = this.#loopback();
      if (!implicit && udpPorts.hasDeclared()) {
        if (port === 0) {
          port = udpPorts.unclaimedDeclared();
          if (port === 0) throw EADDRINUSE(address, 0);
        } else if (!udpPorts.isDeclared(port)) {
          throw EADDRNOTAVAIL(address, port);
        }
      }
      if (port === 0) {
        port = udpPorts.ephemeral();
        if (port === 0) throw EADDRINUSE(address, 0);
      }
      if (!udpPorts.tryBind(port, this.#reuse)) {
        throw EADDRINUSE(address, port);
      }
      const family = isIP(address) === 6 ? "IPv6" : "IPv4";
      this.#address = { address, family, port };
      udpPorts.setHandler(port, this.#handler);
      nextTick(() => {
        if (!this.#closed) this.emit("listening");
      });
    }

    bind(...args) {
      this.#healthCheck();
      if (this.#address !== null) {
        throw ERR_SOCKET_ALREADY_BOUND();
      }
      const last = args[args.length - 1];
      if (typeof last === "function") {
        this.once("listening", last);
      }

      let [port, address] = args;
      if (port !== null && typeof port === "object") {
        const options = port;
        address = options.address ?? "";
        port = options.port;
      } else if (typeof address === "function") {
        address = "";
      }
      const portNumber = port == null ? 0 : validatePort(port, "Port");
      let host;
      if (address === undefined || address === null || address === "") {
        host = this.type === "udp6" ? DEFAULT_IPV6_ADDR : DEFAULT_IPV4_ADDR;
      } else {
        validateString(address, "address");
        host = address;
      }

      try {
        this.#bind(portNumber, host, false);
      } catch (err) {
        nextTick(() => {
          this.emit("error", err);
        });
      }
      return this;
    }

    send(buffer, offset, length, port, address, callback) {
      let list;
      const connected = this.#remote !== null;
      if (!connected) {
        if (address || (port && typeof port !== "function")) {
          buffer = sliceBuffer(buffer, offset, length);
        } else {
          callback = port;
          port = offset;
          address = length;
        }
      } else {
        if (typeof length === "number") {
          buffer = sliceBuffer(buffer, offset, length);
          if (typeof port === "function") {
            callback = port;
            port = null;
          }
        } else {
          callback = offset;
        }
        if (port || address) {
          throw ERR_SOCKET_DGRAM_IS_CONNECTED();
        }
      }

      if (!ArrayBuffer.isView(buffer)) {
        if (typeof buffer === "string") {
          list = [Buffer.from(buffer)];
        } else if (Array.isArray(buffer)) {
          list = fixBufferList(buffer);
          if (list === null) {
            throw ERR_INVALID_ARG_TYPE(
              "buffer list arguments",
              ["Buffer", "TypedArray", "DataView", "string"],
              buffer,
            );
          }
        } else {
          throw ERR_INVALID_ARG_TYPE(
            "buffer",
            ["Buffer", "TypedArray", "DataView", "string"],
            buffer,
          );
        }
      } else {
        list = [
          new Uint8Array(buffer.buffer, buffer.byteOffset, buffer.byteLength),
        ];
      }

      let portNumber = 0;
      if (!connected) {
        portNumber = validatePort(port, "Port", false);
      }

      if (typeof callback !== "function") {
        callback = undefined;
      }
      if (typeof address === "function") {
        callback = address;
        address = undefined;
      } else if (address != null) {
        validateString(address, "address");
      }
      const cb = callback;

      this.#healthCheck();
      if (this.#address === null) {
        this.#bind(0, this.#loopback(), true);
      }

      if (list.length === 0) {
        list.push(Buffer.alloc(0));
      }
      const msg = toBuffer(list);

      let destAddress;
      let destPort;
      if (this.#remote !== null) {
        destAddress = this.#remote.address;
        destPort = this.#remote.port;
      } else {
        destAddress = address ? address : this.#loopback();
        destPort = portNumber;
      }
      if (destAddress === "localhost") destAddress = this.#loopback();

      const key = flowKey(destAddress, destPort);
      let flow = this.#flows.get(key);
      if (flow === undefined) {
        try {
          const target =
            isIP(destAddress) === 6 && !destAddress.startsWith("[")
              ? `[${destAddress}]:${destPort}`
              : `${destAddress}:${destPort}`;
          const socket = __celld.__cfSockets.connect(target, {
            protocol: "udp",
          });
          flow = {
            socket,
            reader: socket.readable.getReader(),
            writer: socket.writable.getWriter(),
          };
          this.#flows.set(key, flow);
          this.#pumpOutboundFlow(
            key,
            this.#rinfo(destAddress, destPort),
            flow,
          );
        } catch (err) {
          if (cb !== undefined) {
            nextTick(cb, err);
          } else {
            nextTick(() => this.emit("error", err));
          }
          return;
        }
      }
      const payload = new Uint8Array(msg.buffer, msg.byteOffset, msg.length);
      flow.writer.write(payload).then(
        () => {
          cb?.(null, msg.length);
        },
        (err) => {
          if (cb !== undefined) {
            cb(err);
          } else {
            this.emit("error", err);
          }
        },
      );
    }

    sendto(buffer, offset, length, port, address, callback) {
      validateNumber(offset, "offset");
      validateNumber(length, "length");
      validateNumber(port, "port");
      validateString(address, "address");
      this.send(buffer, offset, length, port, address, callback);
    }

    connect(port, address, callback) {
      const portNumber = validatePort(port, "Port", false);
      if (typeof address === "function") {
        callback = address;
        address = undefined;
      } else if (address !== undefined) {
        validateString(address, "address");
      }
      this.#healthCheck();
      if (this.#remote !== null) {
        throw ERR_SOCKET_DGRAM_IS_CONNECTED();
      }
      if (typeof callback === "function") {
        this.once("connect", callback);
      }
      if (this.#address === null) {
        this.#bind(0, this.#loopback(), true);
      }
      let host = address === undefined ? this.#loopback() : address;
      if (host === "localhost") host = this.#loopback();
      this.#remote = {
        address: host,
        family: isIP(host) === 6 ? "IPv6" : "IPv4",
        port: portNumber,
      };
      nextTick(() => {
        if (!this.#closed) this.emit("connect");
      });
    }

    disconnect() {
      this.#healthCheck();
      if (this.#remote === null) {
        throw ERR_SOCKET_DGRAM_NOT_CONNECTED();
      }
      this.#remote = null;
    }

    close(callback) {
      if (typeof callback === "function") {
        this.once("close", callback);
      }
      this.#healthCheck();
      this.#closed = true;
      if (this.#address !== null) {
        udpPorts.clearHandler(this.#address.port, this.#handler);
        udpPorts.release(this.#address.port);
      }
      for (const flow of this.#flows.values()) {
        flow.reader.cancel().catch(() => {});
        flow.socket?.close().catch(() => {});
      }
      this.#flows.clear();
      nextTick(() => {
        this.emit("close");
      });
      return this;
    }

    async [Symbol.asyncDispose]() {
      if (this.#closed) return;
      await new Promise((resolve) => {
        this.close(resolve);
      });
    }

    address() {
      this.#healthCheck();
      if (this.#address === null) {
        throw EBADF("getsockname");
      }
      return { ...this.#address };
    }

    remoteAddress() {
      this.#healthCheck();
      if (this.#remote === null) {
        throw ERR_SOCKET_DGRAM_NOT_CONNECTED();
      }
      return { ...this.#remote };
    }

    setBroadcast(_flag) {
      this.#healthCheck();
    }

    setTTL(ttl) {
      validateNumber(ttl, "ttl", 1, 255);
      this.#healthCheck();
      return ttl;
    }

    setMulticastTTL(ttl) {
      validateNumber(ttl, "ttl", 0, 255);
      this.#healthCheck();
      return ttl;
    }

    setMulticastLoopback(flag) {
      this.#healthCheck();
      return flag;
    }

    setMulticastInterface(interfaceAddress) {
      validateString(interfaceAddress, "interfaceAddress");
      this.#healthCheck();
    }

    addMembership(multicastAddress, _interfaceAddress) {
      this.#healthCheck();
      if (!multicastAddress) {
        throw ERR_MISSING_ARGS("multicastAddress");
      }
      throw ERR_FEATURE_UNAVAILABLE_ON_PLATFORM("multicast");
    }

    dropMembership(multicastAddress, _interfaceAddress) {
      this.#healthCheck();
      if (!multicastAddress) {
        throw ERR_MISSING_ARGS("multicastAddress");
      }
      throw ERR_FEATURE_UNAVAILABLE_ON_PLATFORM("multicast");
    }

    addSourceSpecificMembership(sourceAddress, groupAddress, _interfaceAddress) {
      this.#healthCheck();
      validateString(sourceAddress, "sourceAddress");
      validateString(groupAddress, "groupAddress");
      throw ERR_FEATURE_UNAVAILABLE_ON_PLATFORM("multicast");
    }

    dropSourceSpecificMembership(
      sourceAddress,
      groupAddress,
      _interfaceAddress,
    ) {
      this.#healthCheck();
      validateString(sourceAddress, "sourceAddress");
      validateString(groupAddress, "groupAddress");
      throw ERR_FEATURE_UNAVAILABLE_ON_PLATFORM("multicast");
    }

    ref() {
      return this;
    }

    unref() {
      return this;
    }

    setRecvBufferSize(size) {
      if (!Number.isInteger(size) || size < 0) {
        throw ERR_SOCKET_BAD_BUFFER_SIZE();
      }
      this.#healthCheck();
      this.#recvBufferSize = size;
    }

    setSendBufferSize(size) {
      if (!Number.isInteger(size) || size < 0) {
        throw ERR_SOCKET_BAD_BUFFER_SIZE();
      }
      this.#healthCheck();
      this.#sendBufferSize = size;
    }

    getRecvBufferSize() {
      this.#healthCheck();
      return this.#recvBufferSize;
    }

    getSendBufferSize() {
      this.#healthCheck();
      return this.#sendBufferSize;
    }

    getSendQueueSize() {
      this.#healthCheck();
      return 0;
    }

    getSendQueueCount() {
      this.#healthCheck();
      return 0;
    }

    #rinfo(address, port) {
      if (this.type === "udp4") {
        const v4 = stripMappedV4(address);
        if (v4 !== undefined) address = v4;
      }
      return {
        address,
        family: isIP(address) === 6 ? "IPv6" : "IPv4",
        port,
      };
    }

    async #pumpOutboundFlow(key, rinfo, flow) {
      try {
        await flow.socket.opened;
        if (this.#closed) {
          await flow.socket.close();
          return;
        }
        for (;;) {
          const { value, done } = await flow.reader.read();
          if (done) break;
          const bytes = value instanceof Uint8Array ? value : value.data;
          const msg = Buffer.from(
            bytes.buffer,
            bytes.byteOffset,
            bytes.byteLength,
          );
          this.emit("message", msg, { ...rinfo, size: msg.length });
        }
      } catch {
        // Connect or read errors are surfaced by writer.write() or close().
      } finally {
        if (this.#flows.get(key) === flow) this.#flows.delete(key);
        await flow.writer.close().catch(() => {});
        await flow.socket.close().catch(() => {});
      }
    }

    async #onFlow(socket) {
      const info = await socket.opened;
      if (this.#closed) {
        await socket.close();
        return;
      }
      const peer = parseAuthority(info.remoteAddress) ?? {
        address: GATEWAY_ADDRESS,
        port: udpPorts.ephemeral(),
      };
      const rinfo = this.#rinfo(peer.address, peer.port);
      const key = flowKey(rinfo.address, rinfo.port);
      const flow = {
        reader: socket.readable.getReader(),
        writer: socket.writable.getWriter(),
      };
      this.#flows.set(key, flow);
      try {
        for (;;) {
          const { value, done } = await flow.reader.read();
          if (done) break;
          const bytes = value instanceof Uint8Array ? value : value.data;
          const msg = Buffer.from(
            bytes.buffer,
            bytes.byteOffset,
            bytes.byteLength,
          );
          this.emit("message", msg, { ...rinfo, size: msg.length });
        }
      } finally {
        if (this.#flows.get(key) === flow) this.#flows.delete(key);
        await flow.writer.close().catch(() => {});
      }
    }
  }

  function createSocket(type, listener) {
    return new Socket(type, listener);
  }

  // -- cloudflare:node connectHandler & handleAsNodeConnection ---------------

  const portFromAuthority = (authority) => {
    const m = typeof authority === "string" ? /:(\d+)$/.exec(authority) : null;
    if (m === null) {
      throw new Error(
        `Failed to determine port for inbound socket from local address ${String(authority)}`,
      );
    }
    const port = Number(m[1]);
    if (!Number.isFinite(port) || port < 0 || port > 65535) {
      throw new Error("Failed to determine port for server");
    }
    return port;
  };

  async function handleAsNodeConnection(socket, env, ctx) {
    syncDeclaredListeners();
    const port = portFromAuthority((await socket.opened).localAddress);
    const udp = socket.protocol === "udp";
    const instance = (udp ? udpPorts : tcpPorts).getHandler(port);
    if (!instance || !("connect" in instance)) {
      const error = new Error(
        udp
          ? `No dgram.Socket is bound to port ${port}. Call socket.bind(${port}) to receive datagrams arriving on that port.`
          : `No net.Server is listening on port ${port}. Call server.listen(${port}) to accept connections arriving on that port.`,
      );
      error.code = "ERR_INVALID_ARG_VALUE";
      throw error;
    }
    await instance.connect(socket, env, ctx);
  }

  function connectHandler(socket, env, ctx) {
    if (socket !== undefined && typeof socket.opened === "object") {
      return handleAsNodeConnection(socket, env, ctx);
    }
    return {
      async connect(s, e, c) {
        await handleAsNodeConnection(s, e, c);
      },
    };
  }

  const dgramExports = {
    Socket,
    createSocket,
    _createSocketHandle: () => null,
  };
  dgramExports.default = dgramExports;

  __celld.__udpPorts = udpPorts;
  __celld.__tcpPorts = tcpPorts;
  __celld.__dgramModule = dgramExports;
  __celld.__cfNode = {
    connectHandler,
    handleAsNodeConnection,
  };
})();

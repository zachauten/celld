// A fake SIP peer over UDP for end-to-end tests. It sends requests, keeps every
// message it receives in arrival order, and answers inbound requests, so it can
// be a caller, a callee or a carrier.
import dgram from "node:dgram";
import { createHash, randomBytes } from "node:crypto";
import { once } from "node:events";

const COMPACT = {
  v: "via",
  f: "from",
  t: "to",
  i: "call-id",
  m: "contact",
  l: "content-length",
  c: "content-type",
};

function headerName(name) {
  const lower = name.toLowerCase();
  return COMPACT[lower] ?? lower;
}

export const token = () => randomBytes(8).toString("hex");

const md5 = (text) => createHash("md5").update(text).digest("hex");

/** The Authorization value that answers a Digest `challenge`. */
export function authorization(challenge, { method, uri, username, password }) {
  const [, realm] = /realm="([^"]*)"/.exec(challenge);
  const [, nonce] = /nonce="([^"]*)"/.exec(challenge);
  const cnonce = token();
  const nc = "00000001";
  const ha1 = md5(`${username}:${realm}:${password}`);
  const response = md5(`${ha1}:${nonce}:${nc}:${cnonce}:auth:${md5(`${method}:${uri}`)}`);
  return `Digest username="${username}", realm="${realm}", nonce="${nonce}", uri="${uri}", ` +
    `response="${response}", algorithm=MD5, cnonce="${cnonce}", qop=auth, nc=${nc}`;
}

export function parseMessage(data) {
  const split = data.indexOf("\r\n\r\n");
  const head = data
    .subarray(0, split < 0 ? data.length : split)
    .toString("utf8")
    .replace(/\r\n[ \t]+/g, " ");
  const [startLine, ...lines] = head.split("\r\n");
  const headers = lines.filter(Boolean).map((line) => {
    const colon = line.indexOf(":");
    return [line.slice(0, colon).trim(), line.slice(colon + 1).trim()];
  });
  const message = {
    startLine,
    headers,
    body: split < 0 ? "" : data.subarray(split + 4).toString("utf8"),
    getAll(name) {
      const wanted = headerName(name);
      return headers.filter(([n]) => headerName(n) === wanted).map(([, v]) => v);
    },
    get(name) {
      return this.getAll(name)[0] ?? null;
    },
  };
  const parts = startLine.split(" ");
  if (parts[0] === "SIP/2.0") {
    message.status = Number(parts[1]);
    message.reason = parts.slice(2).join(" ");
  } else {
    [message.method, message.uri] = parts;
  }
  return message;
}

export function formatMessage(startLine, headers, body = "") {
  const lines = [startLine];
  for (const [name, value] of headers) lines.push(`${name}: ${value}`);
  lines.push(`Content-Length: ${Buffer.byteLength(body)}`);
  return `${lines.join("\r\n")}\r\n\r\n${body}`;
}

export class Peer {
  /** Every received message, in arrival order. */
  messages = [];
  #socket;
  #waiters = new Set();
  #taken = new Set();
  #handlers = [];

  /** `target` is the default destination, as `{ host, port }`. */
  static async open({ target, host = "127.0.0.1", port = 0 } = {}) {
    const peer = new Peer();
    peer.host = host;
    peer.target = target;
    peer.#socket = dgram.createSocket("udp4");
    peer.#socket.on("message", (data, from) => peer.#receive(data, from));
    peer.#socket.bind(port, host);
    await once(peer.#socket, "listening");
    peer.port = peer.#socket.address().port;
    return peer;
  }

  async close() {
    for (const waiter of this.#waiters) {
      clearTimeout(waiter.timer);
      waiter.reject(new Error("peer closed"));
    }
    this.#waiters.clear();
    await new Promise((resolve) => this.#socket.close(resolve));
  }

  #receive(data, from) {
    // Ignore CRLF keepalives.
    if (data.toString("utf8").trim() === "") return;
    const message = parseMessage(data);
    message.source = { host: from.address, port: from.port };
    this.messages.push(message);
    for (const waiter of this.#waiters) {
      if (waiter.predicate(message)) {
        this.#waiters.delete(waiter);
        this.#taken.add(message);
        clearTimeout(waiter.timer);
        waiter.resolve(message);
        break;
      }
    }
    if (message.method) {
      for (const handler of this.#handlers) handler(message);
    }
  }

  /** Call `handler` for every inbound request, for example to auto-answer. */
  onRequest(handler) {
    this.#handlers.push(handler);
  }

  /** Send a raw message. */
  send(data, to = this.target) {
    this.#socket.send(data, to.port, to.host);
  }

  /**
   * Resolve with the first message that matches and that no earlier call to
   * waitFor returned, whether it has arrived yet or not.
   */
  waitFor(predicate, { timeoutMs = 5000 } = {}) {
    const found = this.messages.find(
      (m) => !this.#taken.has(m) && predicate(m),
    );
    if (found) {
      this.#taken.add(found);
      return Promise.resolve(found);
    }
    return new Promise((resolve, reject) => {
      const waiter = { predicate, resolve, reject };
      waiter.timer = setTimeout(() => {
        this.#waiters.delete(waiter);
        const seen = this.messages.map((m) => m.startLine).join(" | ");
        reject(new Error(`no matching SIP message in ${timeoutMs}ms; saw: ${seen}`));
      }, timeoutMs);
      this.#waiters.add(waiter);
    });
  }

  /**
   * Build and send a new request. The returned handle identifies the
   * transaction for waitResponse, responses, cancel and ack.
   */
  request(method, uri, {
    to = this.target,
    callId = `${token()}@${this.host}`,
    cseq = 1,
    branch = `z9hG4bK${token()}`,
    fromTag = token(),
    from = `<sip:peer@${this.host}:${this.port}>;tag=${fromTag}`,
    toHeader = `<${uri}>`,
    headers = [],
    body = "",
    // The Contact value, or null to send none.
    contact = `<sip:peer@${this.host}:${this.port}>`,
  } = {}) {
    const sent = { method, uri, to, callId, cseq, branch, from, toHeader, contact };
    this.#transmit(sent, { method, extra: headers, body });
    return sent;
  }

  #transmit(sent, { method, uri = sent.uri, branch = sent.branch, toHeader = sent.toHeader, extra = [], body = "" }) {
    const headers = [
      ["Via", `SIP/2.0/UDP ${this.host}:${this.port};branch=${branch};rport`],
      ["Max-Forwards", "70"],
      ["From", sent.from],
      ["To", toHeader],
      ["Call-ID", sent.callId],
      ["CSeq", `${sent.cseq} ${method}`],
      ...(sent.contact === null ? [] : [["Contact", sent.contact]]),
      ...extra,
    ];
    this.send(formatMessage(`${method} ${uri} SIP/2.0`, headers, body), sent.to);
  }

  /** CANCEL a sent INVITE: the same URI, branch, Call-ID, From, To and CSeq. */
  cancel(sent) {
    this.#transmit(sent, { method: "CANCEL" });
    return { ...sent, method: "CANCEL" };
  }

  /** ACK a final response to a sent INVITE (RFC 3261 §13.2.2.4 and §17.1.1.3). */
  ack(sent, response) {
    const ok = response.status < 300;
    const contact = response.get("contact")?.match(/<([^>]+)>/)?.[1];
    this.#transmit(sent, {
      method: "ACK",
      // A 2xx ACK is its own transaction; a non-2xx ACK belongs to the INVITE.
      branch: ok ? `z9hG4bK${token()}` : sent.branch,
      uri: ok ? contact ?? sent.uri : sent.uri,
      toHeader: response.get("to"),
    });
  }

  /** All responses received so far for a sent request. */
  responses(sent) {
    return this.messages.filter((m) => isResponseTo(m, sent));
  }

  /** Wait for a response to a sent request, by default a final one. */
  waitResponse(sent, predicate = (m) => m.status >= 200, options) {
    return this.waitFor((m) => isResponseTo(m, sent) && predicate(m), options);
  }

  /**
   * Answer an inbound request, as the callee or the carrier. A null `toTag`
   * adds none.
   */
  reply(request, status, reason, { headers = [], body = "", toTag = token() } = {}) {
    let to = request.get("to");
    if (status > 100 && toTag !== null && !/;tag=/i.test(to)) to += `;tag=${toTag}`;
    const all = [
      ...request.getAll("via").map((via) => ["Via", via]),
      ["From", request.get("from")],
      ["To", to],
      ["Call-ID", request.get("call-id")],
      ["CSeq", request.get("cseq")],
      ...headers,
    ];
    this.send(formatMessage(`SIP/2.0 ${status} ${reason}`, all, body), request.source);
  }
}

function isResponseTo(message, sent) {
  return message.status !== undefined &&
    message.get("call-id") === sent.callId &&
    message.get("cseq") === `${sent.cseq} ${sent.method}`;
}

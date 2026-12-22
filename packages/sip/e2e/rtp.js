// A fake RTP endpoint over UDP for end-to-end tests: G.711 frames of 20 ms,
// and the RTCP BYE of a peer that goes away.
import assert from "node:assert/strict";
import dgram from "node:dgram";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import { setTimeout as sleep } from "node:timers/promises";

export const PCMU = 0;
export const PCMA = 8;

/** An SDP offer or answer for one audio stream at `port`. */
export function sdp(port, { codecs = [PCMU], direction = null, dtmf = false } = {}) {
  const names = { [PCMU]: "PCMU", [PCMA]: "PCMA", 101: "telephone-event" };
  if (dtmf) codecs = [...codecs, 101];
  return `v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\n` +
    `m=audio ${port} RTP/AVP ${codecs.join(" ")}\r\n` +
    codecs.map((pt) => `a=rtpmap:${pt} ${names[pt]}/8000\r\n`).join("") +
    (direction ? `a=${direction}\r\n` : "");
}

/** Where an SDP body says to send audio, and the payload types that it lists. */
export function mediaOf(body) {
  const host = /^c=IN IP[46] (\S+)/m.exec(body)?.[1];
  const audio = /^m=audio (\d+) (\S+) ([\d ]+)/m.exec(body);
  assert.ok(host && audio, `no audio in SDP:\n${body}`);
  return {
    host,
    port: Number(audio[1]),
    protocol: audio[2],
    payloadTypes: audio[3].trim().split(" ").map(Number),
  };
}

export class RtpPeer {
  /** The audio packets received, as `{ payloadType, sequence, timestamp, ssrc, payload }`. */
  packets = [];
  #socket;
  #sequence = 1;
  #timestamp = 160;
  #ssrc = randomBytes(4).readUInt32BE(0);
  #marks = 0;

  static async open() {
    const peer = new RtpPeer();
    peer.#socket = dgram.createSocket("udp4");
    peer.#socket.on("message", (data) => peer.#receive(data));
    peer.#socket.bind(0, "127.0.0.1");
    await once(peer.#socket, "listening");
    peer.port = peer.#socket.address().port;
    return peer;
  }

  async close() {
    await new Promise((resolve) => this.#socket.close(resolve));
  }

  #receive(data) {
    // RTCP shares the port: its second byte is a packet type from 192 to 223.
    if (data.length < 12 || (data[1] >= 192 && data[1] <= 223)) return;
    this.packets.push({
      payloadType: data[1] & 0x7f,
      sequence: data.readUInt16BE(2),
      timestamp: data.readUInt32BE(4),
      ssrc: data.readUInt32BE(8),
      payload: data.subarray(12),
    });
  }

  send(to, payload, payloadType = PCMU) {
    const header = Buffer.alloc(12);
    header[0] = 0x80;
    header[1] = payloadType;
    header.writeUInt16BE(this.#sequence++ & 0xffff, 2);
    header.writeUInt32BE(this.#timestamp >>> 0, 4);
    header.writeUInt32BE(this.#ssrc, 8);
    this.#timestamp += payload.length;
    this.#socket.send(Buffer.concat([header, payload]), to.port, to.host);
  }

  /** A DTMF digit as telephone events (RFC 4733), with payload type 101. */
  async dtmf(to, digit) {
    const event = "0123456789*#ABCD".indexOf(digit);
    const timestamp = this.#timestamp;
    // Three packets while the key is down, and the end three times.
    for (const [duration, end] of [[160, 0], [320, 0], [480, 0], [640, 1], [640, 1], [640, 1]]) {
      const payload = Buffer.alloc(4);
      payload[0] = event;
      payload[1] = (end << 7) | 10;
      payload.writeUInt16BE(duration, 2);
      this.#timestamp = timestamp;
      this.send(to, payload, 101);
      await sleep(20);
    }
    this.#timestamp = timestamp + 640;
  }

  /** Say that this endpoint is gone (RFC 3550 §6.6). */
  bye(to) {
    const packet = Buffer.alloc(8);
    packet[0] = 0x81;
    packet[1] = 203;
    packet.writeUInt16BE(1, 2);
    packet.writeUInt32BE(this.#ssrc, 4);
    this.#socket.send(packet, to.port, to.host);
  }

  /** A frame that no other frame of this process looks like. */
  frame() {
    const frame = Buffer.alloc(160, 0x55);
    frame.writeUInt32BE(this.port, 0);
    frame.writeUInt32BE(++this.#marks, 4);
    return frame;
  }

  /**
   * Send frames to `to`, one each 20 ms, until one of them arrives at
   * `listener` unchanged. Returns that packet.
   */
  async speakUntilHeard(to, listener, { payloadType = PCMU, timeoutMs = 3000 } = {}) {
    const sent = [];
    const before = listener.packets.length;
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const frame = this.frame();
      sent.push(frame);
      this.send(to, frame, payloadType);
      await sleep(20);
      const heard = listener.packets.slice(before)
        .find(({ payload }) => sent.some((frame) => frame.equals(payload)));
      if (heard) return heard;
      assert.ok(Date.now() < deadline, `no audio from port ${this.port} at ${listener.port}`);
    }
  }

  /** Send frames to `to` for `ms`, and return how many of them reached `listener`. */
  async speakFor(to, listener, ms, payloadType = PCMU) {
    const sent = [];
    const before = listener.packets.length;
    for (const deadline = Date.now() + ms; Date.now() < deadline; await sleep(20)) {
      const frame = this.frame();
      sent.push(frame);
      this.send(to, frame, payloadType);
    }
    await sleep(100);
    return listener.packets.slice(before)
      .filter(({ payload }) => sent.some((frame) => frame.equals(payload))).length;
  }
}

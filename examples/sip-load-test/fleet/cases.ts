// Calls that involve two nodes, and nodes that restart. ../fleet.ts runs these
// cases on this machine, and deploy/fly/suite/fleet_suite.ts on a real fleet.
//
// The phones are plain sockets, because they do what SIPp cannot: they show an
// address that nobody can reach, and check where each packet comes from.

import dgram from "node:dgram";
import net from "node:net";

/** A node of the fleet that has the Worker in this directory. */
export interface FleetNode {
  /** Where the SIP listener of the node is, on UDP and TCP. */
  readonly sip: { address: string; port: number };
  /** The JSON at this path of the Worker, from this node. */
  get(path: string): Promise<unknown>;
  /** Ask the node to stop, and wait until it has. */
  stop(): Promise<void>;
  /** Stop it and start it again as the same node. */
  restart(): Promise<void>;
}

export interface Setup {
  /** The address of this machine, where the nodes reach the phones. */
  local: string;
  /** `CELLD_SIP_DRAIN_MAX_S` on every node. */
  drainS: number;
}

export type Case = [string, (a: FleetNode, b: FleetNode, setup: Setup) => Promise<void>];

/** What a phone behind a NAT writes in its Contact. */
const PRIVATE = "192.0.2.10:5060";

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

function check(ok: unknown, what: string): asserts ok {
  if (!ok) throw new Error(what);
}

// ---------------------------------------------------------------------------
// Phones
// ---------------------------------------------------------------------------

interface Endpoint {
  address: string;
  port: number;
}

interface Message {
  text: string;
  from: Endpoint;
}

const isSame = (a: Endpoint, b: Endpoint) => a.address === b.address && a.port === b.port;
const show = ({ address, port }: Endpoint) => `${address} port ${port}`;

const header = (message: string, name: string) =>
  new RegExp(`^${name}: (.*)$`, "im").exec(message)?.[1].trim() ?? "";

class Phone {
  readonly #inbox: Message[] = [];
  #wake = () => {};

  private constructor(
    readonly transport: "UDP" | "TCP",
    readonly user: string,
    readonly send: (text: string, to: Endpoint) => void,
    readonly close: () => void,
  ) {}

  static async udp(user: string, { local }: Setup): Promise<Phone> {
    const socket = dgram.createSocket(net.isIPv6(local) ? "udp6" : "udp4");
    await new Promise<void>((resolve) => socket.bind(0, local, resolve));
    const send = (text: string, to: Endpoint) => socket.send(text, to.port, to.address);
    const phone = new Phone("UDP", user, send, () => socket.close());
    socket.on("message", (data, from) => phone.#take(data.toString(), from));
    return phone;
  }

  static async tcp(user: string, node: FleetNode): Promise<Phone> {
    const socket = net.connect(node.sip.port, node.sip.address);
    await new Promise((resolve) => socket.once("connect", resolve));
    const phone = new Phone("TCP", user, (text) => socket.write(text), () => socket.destroy());
    socket.on("data", (data) => phone.#take(data.toString(), node.sip));
    return phone;
  }

  #take(text: string, from: Endpoint) {
    this.#inbox.push({ text, from });
    this.#wake();
  }

  /** The next message that starts like this. It leaves the others alone. */
  async expect(start: string, limitMs = 5_000): Promise<Message> {
    const deadline = Date.now() + limitMs;
    while (true) {
      const found = this.#inbox.findIndex(({ text }) => text.startsWith(start));
      if (found >= 0) return this.#inbox.splice(found, 1)[0];
      const left = deadline - Date.now();
      const got = this.#inbox.map(({ text }) => text.split("\r\n")[0]).join(" | ");
      check(left > 0, `${this.user} got no ${JSON.stringify(start)}, only: ${got}`);
      await Promise.race([new Promise<void>((resolve) => this.#wake = resolve), sleep(left)]);
    }
  }

  request(method: string, user: string, options: { callId?: string; cseq?: number; to?: string; body?: string } = {}) {
    const { callId = crypto.randomUUID(), cseq = 1, to = `<sip:${user}@fleet.test>`, body = "" } = options;
    return [
      `${method} sip:${user}@fleet.test SIP/2.0`,
      `Via: SIP/2.0/${this.transport} ${PRIVATE};rport;branch=z9hG4bK${crypto.randomUUID()}`,
      `From: <sip:${this.user}@fleet.test>;tag=phone`,
      `To: ${to}`,
      `Call-ID: ${callId}`,
      `CSeq: ${cseq} ${method}`,
      `Contact: <sip:${this.user}@${PRIVATE}>`,
      "Max-Forwards: 70",
      ...(body ? ["Content-Type: application/sdp"] : []),
      `Content-Length: ${body.length}`,
      "",
      body,
    ].join("\r\n");
  }

  /** Answer what a node sent, over the way it came. */
  respond({ text, from }: Message, status: string) {
    const to = header(text, "To");
    this.send([
      `SIP/2.0 ${status}`,
      ...text.split("\r\n").filter((line) => /^(Via|From|Call-ID|CSeq):/i.test(line)),
      `To: ${to}${to.includes(";tag=") ? "" : ";tag=phone"}`,
      `Contact: <sip:${this.user}@${PRIVATE}>`,
      "Content-Length: 0",
      "",
      "",
    ].join("\r\n"), from);
  }

  async register(node: FleetNode) {
    this.send(this.request("REGISTER", this.user), node.sip);
    await this.expect("SIP/2.0 200");
  }

  /** Call `user`, and return the answer once the ACK for it is out. */
  async call(node: FleetNode, user: string, body = ""): Promise<Message> {
    const callId = crypto.randomUUID();
    this.send(this.request("INVITE", user, { callId, body }), node.sip);
    const answer = await this.expect("SIP/2.0 200", 10_000);
    const to = header(answer.text, "To");
    this.send(this.request("ACK", user, { callId, to }), node.sip);
    return answer;
  }
}

/** `node` calls a registered phone, which rings, answers and is hung up on. */
async function reach(node: FleetNode, phone: Phone, through: FleetNode) {
  const result = node.get(`/${phone.user}/call`);
  const invite = await phone.expect("INVITE");
  // A NAT lets nothing else in than what comes from where the phone registered.
  check(isSame(invite.from, through.sip), `the INVITE came from ${show(invite.from)}`);
  phone.respond(invite, "180 Ringing");
  phone.respond(invite, "200 OK");
  await phone.expect("ACK");
  const bye = await phone.expect("BYE");
  check(isSame(bye.from, through.sip), `the BYE came from ${show(bye.from)}`);
  phone.respond(bye, "200 OK");
  const seen = JSON.stringify(await result);
  check(seen === "[180,200,200]", `the application saw ${seen}`);
}

// ---------------------------------------------------------------------------
// Cases
// ---------------------------------------------------------------------------

/** An SDP offer that nobody sends audio for. */
function offer({ local }: Setup): string {
  const address = `IN IP${net.isIPv6(local) ? 6 : 4} ${local}`;
  const lines = ["v=0", `o=- 1 1 ${address}`, "s=-", `c=${address}`, "t=0 0", "m=audio 40000 RTP/AVP 0"];
  return lines.map((line) => `${line}\r\n`).join("");
}

/** These can run at the same time on one pair of nodes. */
export const cases: Case[] = [
  ["an answer from an application on the other node", async (a, b, setup) => {
    await b.get("/later/where");
    const phone = await Phone.udp("caller1", setup);
    const { from } = await phone.call(a, "later");
    check(isSame(from, a.sip), `the answer came from ${show(from)}`);
  }],
  ["a BYE to a caller behind a NAT", async (a, b, setup) => {
    await b.get("/nat/where");
    const phone = await Phone.udp("caller2", setup);
    await phone.call(a, "nat");
    await sleep(200);
    const status = b.get("/nat/hangup");
    const bye = await phone.expect("BYE");
    check(isSame(bye.from, a.sip), `the BYE came from ${show(bye.from)}`);
    phone.respond(bye, "200 OK");
    check(await status === 200, "the application did not get the 200");
  }],
  ["a call to a phone on the other node", async (a, b, setup) => {
    for (const transport of ["udp", "tcp"]) {
      await b.get(`/phone-${transport}/where`);
      const phone = transport === "udp"
        ? await Phone.udp("phone-udp", setup)
        : await Phone.tcp("phone-tcp", a);
      await phone.register(a);
      await reach(b, phone, a);
    }
  }],
  ["giving up on a phone on the other node", async (a, b, setup) => {
    await b.get("/patient/where");
    const phone = await Phone.udp("patient", setup);
    await phone.register(a);
    const result = b.get("/patient/call?giveUpMs=500");
    phone.respond(await phone.expect("INVITE"), "180 Ringing");
    phone.respond(await phone.expect("CANCEL"), "200 OK");
    check(JSON.stringify(await result) === '[180,"TimeoutError"]', JSON.stringify(await result));
  }],
  ["a phone that hung up its connection", async (a, b, setup) => {
    await b.get("/gone/where");
    const phone = await Phone.tcp("gone", a);
    await phone.register(a);
    phone.close();
    await sleep(200);
    const started = Date.now();
    const seen = JSON.stringify(await b.get("/gone/call"));
    check(seen === '["SIP_FLOW_CLOSED"]', `the application saw ${seen}`);
    check(Date.now() - started < 2_000, "it took too long to tell");
  }],
];

/** These stop node `a`, so each needs a pair of its own, or its turn. */
export const restarts: Case[] = [
  ["keepalives, and phones after their node restarts", async (a, b, setup) => {
    const phone = await Phone.udp("roamer", setup);
    const lost = await Phone.tcp("lost", a);
    await b.get("/roamer/where");
    await b.get("/lost/where");
    await phone.register(a);
    await lost.register(a);
    const ping = await phone.expect("\r\n", 30_000);
    check(isSame(ping.from, a.sip), `the keepalive came from ${show(ping.from)}`);
    await a.restart();
    await reach(b, phone, a);
    const seen = JSON.stringify(await b.get("/lost/call"));
    check(seen === '["SIP_FLOW_CLOSED"]', `the application saw ${seen}`);
  }],
  ["a drain with one call ringing and one live", async (a, b, setup) => {
    await a.get("/live/where");
    await b.get("/ringing/where");
    const live = await Phone.udp("talker", setup);
    await live.call(a, "live", offer(setup));
    const ringing = await Phone.udp("waiter", setup);
    const answered = ringing.call(a, "ringing");
    await ringing.expect("SIP/2.0 180");

    const started = Date.now();
    const stopped = a.stop();
    await sleep(300);
    const late = await Phone.udp("late", setup);
    late.send(late.request("INVITE", "nobody"), a.sip);
    await late.expect("SIP/2.0 503");
    // The other node takes the calls from here.
    late.send(late.request("OPTIONS", "nobody"), b.sip);
    await late.expect("SIP/2.0 200");
    await answered;
    // When the drain has taken its time, the application hangs up.
    const drainMs = setup.drainS * 1_000;
    const bye = await live.expect("BYE", drainMs + 5_000);
    const waitedMs = Date.now() - started;
    live.respond(bye, "200 OK");
    check(waitedMs > drainMs - 1_000, `the live call was cut off after ${waitedMs} ms`);
    await stopped;
  }],
  ["a second stop signal skips the drain", async (a, _, setup) => {
    await a.get("/live/where");
    const live = await Phone.udp("talker", setup);
    await live.call(a, "live", offer(setup));
    const started = Date.now();
    a.stop();
    await sleep(500);
    await a.stop();
    check(Date.now() - started < setup.drainS * 1_000, "the node went on waiting");
  }],
];

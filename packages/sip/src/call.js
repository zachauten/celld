// The Call Durable Object, one per call, named after the caller's Call-ID: a
// back-to-back user agent with leg "a" to the caller and leg "b" to the callee.
// It never calls respond(), which the Worker does with what sip() returns.
//
// The caller's RTP can also end here: see call-media.js. A transfer adds leg
// "c" until it has taken the place of "b".
//
// A request for the call can arrive while another one waits for the network, so
// every state change is made without an await in it, and everything that awaits
// checks `alive(call)` afterwards. The states are inviting, unacked, active and
// ended; without a stored call the object is idle. An ended call is kept for a
// while, for what its peers send again, and then deleted.
import { send, SipHeaders, SipRequest } from "celld:sip";
import { DurableObject } from "cloudflare:workers";
import { anchor, answer as answerMode, transfer } from "./call-media.js";
import {
  admitInvite,
  attemptFailure,
  bLegCallId,
  callerUri,
  cdrOf,
  cseqNumber,
  failureResponse,
  gatewayReport,
  identifyCaller,
  inviteProblem,
  matchLeg,
  maxForwards,
  nextStep,
  NOT_FOUND,
  numberUser,
  otherSide,
  PENDING,
  planAction,
  UNAVAILABLE,
  uriCandidate,
  userAor,
} from "./core/call.js";
import { contactValue, mayReach, targetHop, withinReach } from "./core/dialog.js";
import { hostPort, uriHost } from "./core/gateways.js";
import { parseUri, tagOf } from "./core/headers.js";
import { splitHostPort, trunksAt } from "./core/net.js";
import { dueNames, nextDue, within } from "./core/timers.js";
import { Dialog } from "./dialog.js";

// The config can set any of these.
const DEFAULTS = {
  setupTimeoutMs: 25_000,
  ackTimeoutMs: 32_000,
  leaseRenewMs: 30_000,
  mediaCheckMs: 30_000,
  maxDurationMs: 3_600_000,
  endedRetentionMs: 600_000,
};
// A request waits 32 seconds for its answer, so a setup must end sooner.
const MAX_SETUP_MS = 30_000;
const ALLOW = "INVITE, ACK, CANCEL, BYE, INFO, OPTIONS";
// The waits before an ACK is sent again: 0.5, 1.5 and 3.5 s after the first one,
// which is when a peer over UDP sends its 2xx again.
const ACK_WAITS_MS = [500, 1_000, 2_000];
const CALL = "call";

const random = (bytes = 8) =>
  Array.from(crypto.getRandomValues(new Uint8Array(bytes)), (b) => b.toString(16).padStart(2, "0"))
    .join("");

const reply = (request, { status, reason }, headers, body) =>
  request.createResponse(status, reason, headers ?? {}, body);

const sdpType = (headers) => headers.get("content-type") ?? "application/sdp";

// How the media of a call flows: `offer` is what leg B is asked, `answer` what
// leg A is told, `reinvite` handles a new offer from `side`, and `close`
// releases what the mode holds, at the end of a call or a failed setup. `offer`
// and `answer` may give `{ status, reason }` to refuse the call with. A mode that
// holds something has `intact`, to tell whether it still does.
const passthrough = {
  offer: (engine, call, request) => ({ body: request.body, contentType: sdpType(request.headers) }),
  answer: (engine, call, response) => ({
    body: response.body,
    contentType: sdpType(response.headers),
  }),
  reinvite: async (engine, call, side, request) => {
    const to = otherSide(side);
    const sent = engine.sendOn(call, to, "INVITE", {
      body: request.body,
      headers: { "Content-Type": sdpType(request.headers) },
    });
    let response;
    try {
      response = await within(sent, engine.config.setupTimeoutMs);
    } catch (error) {
      // A 2xx that comes too late must still be acknowledged.
      engine.ctx.waitUntil(sent.then((late) => late.ok && engine.sendOn(call, to, "ACK")).catch(
        () => {},
      ));
      return attemptFailure(error);
    }
    if (!response.ok) {
      engine.checkDialog(call, to, response.status);
      return failureResponse(response.status, response.reason);
    }
    engine.refresh(call, to, response.headers.get("contact"));
    await engine.sendOn(call, to, "ACK");
    return {
      status: 200,
      reason: "OK",
      body: response.body,
      contentType: sdpType(response.headers),
    };
  },
  close: () => {},
};

/** The media modes by name: those of a forward, and that of an answer. */
export const MEDIA = { passthrough, anchor, answer: answerMode };
const FORWARD_MEDIA = ["passthrough", "anchor"];

/**
 * The logic of one Call object. It is not the Durable Object itself, so that
 * none of this can be called over RPC.
 */
export class CallEngine {
  #call; // the stored call, null without one, undefined until read
  #reinviting = null;
  #transferring = null;

  constructor(ctx, env, configFn, hooks) {
    this.ctx = ctx;
    this.env = env;
    this.configFn = configFn;
    this.hooks = hooks;
  }

  get config() {
    const config = { ...DEFAULTS, ...this.configFn(this.env) };
    config.setupTimeoutMs = Math.min(config.setupTimeoutMs, MAX_SETUP_MS);
    return config;
  }

  /** The one copy of the stored call, or null. */
  get call() {
    if (this.#call === undefined) {
      this.#call = this.ctx.storage.kv.get(CALL) ?? null;
      // Only a restart leaves this behind: nothing is left to finish the setup.
      if (this.#call?.state === "inviting") {
        this.end(this.#call, { status: 500, reason: "interrupted" });
      }
    }
    return this.#call;
  }

  /** Whether `call` is still the call, and has not ended. */
  alive(call) {
    return this.#call === call && call.state !== "ended";
  }

  /** Persist `call`, unless a newer one has taken its place. */
  save(call) {
    if (this.#call === call) this.ctx.storage.kv.put(CALL, call);
  }

  /** A target refresh of one side. A Contact that it may not use is ignored. */
  refresh(call, side, contact) {
    const leg = call.legs[side];
    const { trunk, dialog } = leg;
    // What a private address may be named for depends on where a leg of no
    // trunk is sent. A trunk's leg is judged by the address alone.
    const destination = trunk ? undefined : dialog.destination;
    new Dialog(dialog).refresh(contact, {
      mayUse: (uri) => mayReach({ destination, remoteTarget: uri }, this.config.trunks, trunk),
      mayFollow: this.#mayFollow(trunk),
    });
  }

  // Whether a leg of `trunk` may move its destination to a Contact URI: not to
  // another trunk's address, and with credentials only to one of its own, since
  // a challenge from elsewhere must not get them.
  #mayFollow(trunk) {
    return (uri) => {
      const { trunks } = this.config;
      const hop = targetHop(uri);
      if (!hop || !mayReach({ remoteTarget: uri }, trunks, trunk)) return false;
      if (!trunks?.find(({ name }) => name === trunk)?.auth) return true;
      return trunksAt(splitHostPort(hop.destination), trunks).includes(trunk);
    };
  }

  /** Send a request to one side of the call. */
  sendOn(call, side, method, { body, headers } = {}) {
    return this.#sendOnLeg(call, call.legs[side], method, { body, headers });
  }

  async #sendOnLeg(call, leg, method, init = {}) {
    const { trunks } = this.config;
    if (!leg.trunk && !mayReach(leg.dialog, trunks)) {
      throw new Error("will not send to a trunk address what no trunk asked for");
    }
    // Credentials are never stored: a trunk's are read from config each time.
    let auth = trunks?.find(({ name }) => name === leg.trunk)?.auth;
    if (leg.dialog.ownOnly) {
      const sentTo = splitHostPort(leg.dialog.destination);
      if (!sentTo || !trunksAt(sentTo, trunks).includes(leg.trunk)) auth = undefined;
    }
    // Not `gone`, which says that the peer left, but the dialog is over too.
    if (method === "BYE") leg.hungUp = true;
    const dialog = new Dialog(leg.dialog);
    const response = await dialog.send(method, { ...init, auth, save: () => this.save(call) });
    if (method === "ACK") this.#background(call, "ACK", this.#sendAgain(leg, dialog));
    return response;
  }

  // The runtime absorbs a 2xx that is sent again, so nothing says that our ACK
  // was lost.
  async #sendAgain(leg, dialog) {
    for (const wait of ACK_WAITS_MS) {
      await new Promise((resolve) => setTimeout(resolve, wait));
      if (leg.gone || leg.hungUp) return;
      await dialog.again();
    }
  }

  /**
   * Hang up a leg that the call no longer uses, such as after a transfer: BYE
   * it unless it said BYE itself, and release its trunk lease.
   */
  dropLeg(call, leg) {
    if (!leg.gone) {
      leg.gone = true;
      this.#background(call, "BYE", this.#sendOnLeg(call, leg, "BYE"));
    }
    const lease = call.leases.find(({ id }) => id === leg.leaseId);
    if (lease) this.#release(call, lease);
    this.save(call);
  }

  /** After a relayed request: a 481 means that `side` has lost its dialog. */
  checkDialog(call, side, status) {
    if (status !== 481 || !this.alive(call)) return;
    call.legs[side].gone = true;
    if (this.#replacing(call, side)) return this.save(call);
    this.end(call, { reason: "dialog lost" });
  }

  // Whether a transfer is replacing this side, so that losing it does not end the
  // call unless the transfer fails.
  #replacing(call, side) {
    return side === "b" && this.#transferring === call;
  }

  /** Release the trunk leases that are not among `kept`. */
  releaseAllBut(call, kept) {
    for (const lease of call.leases.filter((held) => !kept.has(held))) this.#release(call, lease);
  }

  // Run `promise` to completion after the response, and log a failure.
  #background(call, what, promise) {
    this.ctx.waitUntil(
      Promise.resolve(promise).catch((error) =>
        console.warn(`sip: call=${call.callId} ${what}: ${error?.message}`)
      ),
    );
  }

  /**
   * End the call: BYE the sides in `bye` that have a dialog and have not said
   * BYE themselves, release the leases and report it. Does nothing the second
   * time.
   */
  end(call, { status, reason, bye = ["a", "b", "c"] }) {
    if (call.state === "ended") return;
    call.state = "ended";
    call.endedAt = Date.now();
    call.status ??= status;
    call.reason = reason;
    call.deadlines = { purge: call.endedAt + this.config.endedRetentionMs };
    const leases = call.leases.splice(0);
    this.save(call);
    this.#background(call, "alarm", this.schedule(call));
    for (const side of bye) {
      if (call.legs[side] && !call.legs[side].gone) {
        this.#background(call, `BYE ${side}`, this.sendOn(call, side, "BYE"));
      }
    }
    for (const lease of leases) this.#releaseLease(call, lease);
    try {
      MEDIA[call.media]?.close(this, call);
    } catch (error) {
      console.error(`sip: call=${call.callId} media close: ${error?.message}`);
    }
    const cdr = cdrOf(call);
    this.#background(call, "onCallEnd", (async () => await this.hooks.onCallEnd(cdr))());
  }

  async schedule(call) {
    if (this.#call !== call) return;
    const due = nextDue(call.deadlines);
    if (due === null) await this.ctx.storage.deleteAlarm();
    else await this.ctx.storage.setAlarm(due);
  }

  #trunk(name) {
    return this.env.TRUNKS.getByName(name);
  }

  #releaseLease(call, { trunk, id }) {
    this.#background(call, `release ${trunk}`, this.#trunk(trunk).release(id));
  }

  // Give up a lease before the call ends.
  #release(call, lease) {
    const at = call.leases.indexOf(lease);
    if (at < 0) return;
    call.leases.splice(at, 1);
    this.save(call);
    this.#releaseLease(call, lease);
  }

  // Take a channel of a trunk for this call. The result of acquire(), with the
  // `lease` if it was given and the call goes on.
  async #acquire(call, trunk, direction) {
    // A new id each time, so that two uses of one trunk count twice.
    const lease = { trunk, id: random() };
    // Stored first, so that a call that ends meanwhile releases it.
    call.leases.push(lease);
    call.deadlines.lease ??= Date.now() + this.config.leaseRenewMs;
    this.save(call);
    await this.schedule(call);
    const result = await this.#trunk(trunk).acquire(lease.id, { direction });
    if (!this.alive(call)) {
      // The release of end() may have arrived before the acquire did.
      this.#releaseLease(call, lease);
      return { ok: false, status: 487, reason: "Request Terminated" };
    }
    if (!result.ok) this.#release(call, lease);
    return { ...result, lease };
  }

  /** Where one target of a forward can be reached, best first, or why nowhere. */
  async #candidates(call, target) {
    const config = this.config;
    if (target?.trunk !== undefined) {
      const user = numberUser(target.number);
      if (!user) return { refusal: NOT_FOUND };
      const name = String(target.trunk);
      const result = await this.#acquire(call, name, "outbound");
      if (!result.ok) return { refusal: { status: result.status, reason: result.reason } };
      return {
        lease: result.lease,
        candidates: result.gateways.map((gateway) => ({
          uri: `sip:${user}@${uriHost(gateway)}`,
          destination: hostPort(gateway),
          transport: gateway.transport,
          auth: config.trunks?.find((trunk) => trunk.name === name)?.auth,
          trunk: name,
          gateway: gateway.key,
        })),
      };
    }
    if (target?.user !== undefined) {
      const aor = userAor(target.user, config.domain);
      if (!aor) return { refusal: NOT_FOUND };
      const bindings = await this.env.REGISTRAR.getByName(aor).lookup();
      const candidates = bindings
        .filter(({ uri }) => uriCandidate(uri))
        // The Registrar refuses these, but the config can have changed since.
        .filter(({ uri, destination }) =>
          mayReach({ destination, remoteTarget: uri }, config.trunks)
        )
        // To where the REGISTER came from, which a NAT needs.
        .map(({ uri, destination, transport }) => ({ uri, destination, transport }));
      return candidates.length ? { candidates } : { refusal: UNAVAILABLE };
    }
    const candidate = uriCandidate(target?.uri);
    if (!candidate) {
      console.warn(`sip: call=${call.callId} unusable target`);
      return { refusal: NOT_FOUND };
    }
    const { uri: remoteTarget, destination } = candidate;
    // Only a { trunk } target is authorized, counted and reported.
    if (!mayReach({ destination, remoteTarget }, config.trunks)) {
      console.warn(`sip: call=${call.callId} a uri target at a trunk address: use { trunk }`);
      return { refusal: NOT_FOUND };
    }
    return { candidates: [{ ...candidate, auth: target.auth }] };
  }

  /**
   * Call the targets in order until one answers, all before `deadline`.
   * `onAnswer(leg)` must store the new leg; it runs before the ACK is sent, so
   * that a BYE that follows the ACK finds its dialog. Returns `{ leg, response }`
   * with the answered and acknowledged leg, or `{ status, reason }`.
   */
  async dial(call, targets, { offer, from, hops, deadline, onAnswer }) {
    let failure = UNAVAILABLE;
    for (const target of targets) {
      if (!this.alive(call)) break;
      const { candidates, lease, refusal } = await this.#candidates(call, target);
      if (refusal) {
        failure = refusal;
        continue;
      }
      let step = "candidate";
      for (const candidate of candidates) {
        if (!this.alive(call)) break;
        const timeLeft = deadline - Date.now();
        if (timeLeft <= 0) {
          failure = { status: 408, reason: "Request Timeout" };
          step = "stop";
          break;
        }
        const result = await this.#attempt(call, candidate, {
          offer,
          from,
          hops,
          timeLeft,
          onAnswer,
        });
        if (result.leg) {
          result.leg.leaseId = lease?.id;
          this.save(call);
          return result;
        }
        failure = { status: result.status, reason: result.reason };
        step = nextStep(result.outcome);
        if (step !== "candidate") break;
      }
      if (lease) this.#release(call, lease);
      if (step === "stop") break;
    }
    return failure;
  }

  // One INVITE to one place.
  async #attempt(call, candidate, { offer, from, hops, timeLeft, onAnswer }) {
    const { contactHost, trunks } = this.config;
    call.attempt += 1;
    const tag = `bleg-${random()}`;
    const invite = new SipRequest("INVITE", candidate.uri, {
      headers: {
        From: `<${from}>;tag=${tag}`,
        To: `<${candidate.uri}>`,
        "Call-ID": bLegCallId(call.attempt, call.callId),
        CSeq: "1 INVITE",
        "Max-Forwards": String(hops),
        Contact: contactValue(contactHost, candidate.transport),
        Allow: ALLOW,
        "Content-Type": offer.contentType,
      },
      body: offer.body,
    });
    this.save(call);
    const options = {
      destination: candidate.destination,
      transport: candidate.transport,
      contactHost,
      trunk: candidate.trunk,
      mayFollow: this.#mayFollow(candidate.trunk),
    };
    const legOf = (response) => ({
      callId: invite.callId,
      localTag: tag,
      remoteTag: tagOf(response.headers.get("to")),
      uri: candidate.uri,
      trunk: candidate.trunk ?? null,
      dialog: Dialog.answered(invite, response, options).state,
    });
    const report = (result) => {
      const outcome = candidate.gateway && gatewayReport(result);
      if (!outcome) return;
      this.#background(call, "report", this.#trunk(candidate.trunk).report(candidate.gateway, outcome));
    };

    const sent = send(invite, {
      destination: candidate.destination,
      transport: candidate.transport,
      auth: candidate.auth,
    });
    let response;
    try {
      response = await within(sent, timeLeft);
    } catch (error) {
      const failure = attemptFailure(error);
      report(error);
      if (failure.outcome === "timeout") {
        // send() cannot be cancelled, so an answer can still come.
        this.ctx.waitUntil(
          sent.then((late) => late.ok && this.#hangUp(call, legOf(late))).catch((e) =>
            console.log(`sip: call=${call.callId} late attempt: ${e?.message}`)
          ),
        );
      }
      return failure;
    }
    report(response.status);
    if (!response.ok) return attemptFailure(response.status, response.reason);

    const leg = legOf(response);
    // Without a To tag there is no dialog, so nothing can be sent. With one, the
    // phone that answered is hung up.
    if (!leg.remoteTag || (!leg.trunk && !mayReach(leg.dialog, trunks))) {
      const flaw = leg.remoteTag ? "names a trunk address" : "has no To tag";
      console.warn(`sip: call=${call.callId} the answer ${flaw}`);
      if (leg.remoteTag) this.#background(call, "hang up", this.#hangUp(call, leg));
      return { outcome: "rejected", status: 502, reason: "Bad Gateway" };
    }
    if (!this.alive(call)) {
      this.#background(call, "hang up", this.#hangUp(call, leg));
      return { outcome: "rejected", status: 487, reason: "Request Terminated" };
    }
    onAnswer(leg);
    // Nothing is awaited from onAnswer to here: the ACK leaves before any BYE.
    await this.#sendOnLeg(call, leg, "ACK");
    return { leg, response };
  }

  // ACK and then BYE an answer that nobody waits for. `leg` is that attempt's
  // own, which is not one of the call's.
  async #hangUp(call, leg) {
    if (!leg.trunk) leg.dialog = withinReach(leg.dialog, leg.uri, this.config.trunks);
    const acked = this.#sendOnLeg(call, leg, "ACK");
    await acked;
    await this.#sendOnLeg(call, leg, "BYE");
  }

  /** Answer a request: the response, or undefined for none. */
  async sip(request) {
    if (tagOf(request.headers.get("to"))) return this.#inDialog(request);
    if (request.method === "INVITE") return this.#invite(request);
    if (request.method === "ACK") return;
    return reply(request, { status: 405, reason: "Method Not Allowed" }, { Allow: ALLOW });
  }

  async #invite(request) {
    const startedAt = Date.now();
    const tag = `aleg-${random()}`;
    const to = `${request.headers.get("to")};tag=${tag}`;
    const refuse = (refusal, headers) => reply(request, refusal, { To: to, ...headers });
    const cseq = cseqNumber(request.cseq);
    const header = (name) => request.headers.get(name);

    let refusal = admitInvite(this.call, cseq) ?? inviteProblem({
      header,
      headerValues: (name) => request.headers.getAll(name),
      bodyLength: request.body.byteLength,
    });
    if (refusal) return refuse(refusal);

    const config = this.config;
    const { remoteAddress: source, transport } = request;
    const caller = identifyCaller({ source, transport, from: header("from") }, config);
    if (caller.status) return refuse(caller);
    // What we would send the caller later, such as a re-INVITE of the callee,
    // must not name a carrier.
    if (caller.kind !== "trunk" &&
      !mayReach(Dialog.incoming(request, to, config).state, config.trunks)) {
      return refuse({ status: 403, reason: "Forbidden" });
    }
    if (caller.kind === "user") {
      const result = await this.env.REGISTRAR.getByName(caller.aor).authenticate({
        method: request.method,
        uri: request.uri,
        authorization: [
          ...request.headers.getAll("proxy-authorization"),
          ...request.headers.getAll("authorization"),
        ],
        source: request.remoteAddress,
      });
      // Nothing is stored: the retry, with the same Call-ID, finds us idle.
      if (result.challenge) {
        return refuse({ status: 407, reason: "Proxy Authentication Required" }, {
          "Proxy-Authenticate": result.challenge,
        });
      }
      if (!result.ok) return refuse(result);
      if (result.username !== caller.name) return refuse({ status: 403, reason: "Forbidden" });
    }

    // Another INVITE may have got here meanwhile. No await from here to the
    // save, so that only one takes the call.
    refusal = admitInvite(this.call, cseq);
    if (refusal) return refuse(refusal);
    const call = this.#call = {
      state: "inviting",
      callId: request.callId,
      cseq,
      // Goes on counting, so that no B-leg Call-ID is used twice.
      attempt: this.#call?.attempt ?? 0,
      uri: request.uri,
      number: parseUri(request.uri)?.user ?? null,
      from: { kind: caller.kind, name: caller.name },
      media: null,
      legs: {},
      leases: [],
      // In case the setup never finishes.
      deadlines: { setup: startedAt + config.setupTimeoutMs + 5_000 },
      startedAt,
      answeredAt: null,
      endedAt: null,
      status: null,
      reason: null,
    };
    this.save(call);

    const fail = (failure) => {
      this.end(call, { status: failure.status, reason: failure.reason });
      return refuse(failure);
    };
    try {
      await this.schedule(call);
      return await this.#setUp(call, request, { caller, to, tag, fail });
    } catch (error) {
      console.error(`sip: call=${call.callId} setup: ${error?.stack ?? error}`);
      return fail({ status: 500, reason: "Server Internal Error" });
    }
  }

  // From an authorized INVITE to the response for leg A.
  async #setUp(call, request, { caller, to, tag, fail }) {
    const config = this.config;
    const deadline = call.startedAt + config.setupTimeoutMs;
    const over = { status: 487, reason: "Request Terminated" };

    if (caller.kind === "trunk") {
      const result = await this.#acquire(call, caller.name, "inbound");
      if (!result.ok) return fail({ status: result.status, reason: result.reason });
    }
    if (!this.alive(call)) return fail(over);

    const headers = new SipHeaders(request.headers);
    headers.delete("authorization");
    headers.delete("proxy-authorization");
    const invite = { uri: call.uri, number: call.number, from: { ...call.from }, headers };
    // A hook that throws or takes too long is a 500 from the caller of this.
    const action = await within(
      (async () => await this.hooks.onInvite(invite))(),
      deadline - Date.now(),
    );
    if (!this.alive(call)) return fail(over);
    const plan = planAction(action, caller, FORWARD_MEDIA);
    if (plan.invalid) console.error(`sip: call=${call.callId} onInvite returned no action`);
    if (plan.status) return fail(plan);

    call.media = plan.media;
    const mode = MEDIA[plan.media];
    let answer;
    if (plan.action === "answer") {
      answer = await mode.accept(this, call, request, plan);
      if (!this.alive(call)) return fail(over);
    } else {
      const offer = await mode.offer(this, call, request);
      if (!this.alive(call)) return fail(over);
      if (offer.status) return fail(offer);
      // A transfer calls with these too.
      call.hops = maxForwards(request.headers.get("max-forwards"));
      const dialed = await this.dial(call, plan.targets, {
        offer,
        from: callerUri(caller, request.headers.get("from"), config),
        hops: call.hops,
        deadline,
        onAnswer: (leg) => {
          call.legs.b = leg;
          this.save(call);
        },
      });
      if (!this.alive(call)) return fail(over);
      if (!dialed.leg) return fail(dialed);
      answer = await mode.answer(this, call, dialed.response);
      if (!this.alive(call)) return fail(over);
      // The callee hung up before the caller was told of the answer.
      if (dialed.leg.gone) return fail(UNAVAILABLE);
    }
    if (answer.status) return fail(answer);
    call.hops ??= maxForwards(request.headers.get("max-forwards"));

    const trunk = caller.kind === "trunk" ? caller.name : null;
    call.legs.a = {
      callId: call.callId,
      localTag: tag,
      remoteTag: tagOf(request.headers.get("from")),
      trunk,
      dialog: Dialog.incoming(request, to, { contactHost: config.contactHost, trunk }).state,
    };
    call.state = "unacked";
    call.answeredAt = Date.now();
    call.status = 200;
    delete call.deadlines.setup;
    call.deadlines.ack = call.answeredAt + config.ackTimeoutMs;
    if (mode.intact) call.deadlines["media-check"] = call.answeredAt + config.mediaCheckMs;
    this.save(call);
    await this.schedule(call);

    return reply(request, { status: 200, reason: "OK" }, [
      ["To", to],
      ...request.headers.getAll("record-route").map((value) => ["Record-Route", value]),
      ["Contact", contactValue(config.contactHost, request.transport)],
      ["Allow", ALLOW],
      ["Content-Type", answer.contentType],
    ], answer.body);
  }

  async #inDialog(request) {
    const call = this.call;
    const side = matchLeg(call, {
      callId: request.callId,
      from: request.headers.get("from"),
      to: request.headers.get("to"),
    });
    const ok = () => reply(request, { status: 200, reason: "OK" });
    const gone = () => reply(request, { status: 481, reason: "Call/Transaction Does Not Exist" });

    if (request.method === "ACK") {
      if (side) await this.#ack(call, side, cseqNumber(request.cseq));
      return;
    }
    if (!side) return gone();
    switch (request.method) {
      case "BYE":
        // A BYE that crosses ours is in a dialog that we know, so it is fine.
        if (call.state !== "ended") this.#bye(call, side);
        return ok();
      case "INVITE":
        if (call.state === "ended") return gone();
        // Leg c has nobody to talk to yet.
        return side === "c" ? reply(request, PENDING) : this.#reinvite(call, side, request);
      case "INFO":
        if (call.state === "ended") return gone();
        return side === "c" ? reply(request, PENDING) : this.#info(call, side, request);
      case "OPTIONS":
        // Peers ask this to find out whether a call is still up.
        if (call.state === "ended") return gone();
        return reply(request, { status: 200, reason: "OK" }, { Allow: ALLOW });
      default:
        return reply(request, { status: 405, reason: "Method Not Allowed" }, { Allow: ALLOW });
    }
  }

  async #ack(call, side, cseq) {
    // Leg B's ACKs, and the ACKs of a re-INVITE, need nothing: we ACK the other
    // leg as soon as it answers.
    if (side !== "a" || call.state !== "unacked" || cseq !== call.cseq) return;
    call.state = "active";
    delete call.deadlines.ack;
    call.deadlines.duration = Date.now() + this.config.maxDurationMs;
    this.save(call);
    // The callee hung up while we waited for this.
    if (call.legs.b?.gone) return this.end(call, { reason: "callee hung up" });
    MEDIA[call.media].start?.(this, call);
    await this.schedule(call);
  }

  #bye(call, side) {
    call.legs[side].gone = true;
    this.save(call);
    // The transfer sees this.
    if (side === "c" || this.#replacing(call, side)) return;
    // While the call is set up the setup sees this. Before the ACK the caller
    // cannot be sent a BYE (RFC 3261 §15), so that waits for the ACK.
    if (call.state === "inviting" || (call.state === "unacked" && side === "b")) return;
    this.end(call, { reason: side === "a" ? "caller hung up" : "callee hung up" });
  }

  async #reinvite(call, side, request) {
    const refuse = (refusal) => reply(request, refusal);
    if (call.state !== "active" || this.#reinviting === call || this.#transferring === call) {
      return refuse(PENDING);
    }
    if (!request.body.byteLength) {
      return refuse({ status: 488, reason: "Not Acceptable Here" });
    }
    this.#reinviting = call;
    let result;
    try {
      result = await MEDIA[call.media].reinvite(this, call, side, request);
    } finally {
      this.#reinviting = null;
    }
    if (!this.alive(call)) {
      return refuse({ status: 481, reason: "Call/Transaction Does Not Exist" });
    }
    if (result.status !== 200) return refuse(result);
    this.refresh(call, side, request.headers.get("contact"));
    this.save(call);
    return reply(request, result, [
      ...request.headers.getAll("record-route").map((value) => ["Record-Route", value]),
      ["Contact", contactValue(this.config.contactHost, request.transport)],
      ["Content-Type", result.contentType],
    ], result.body);
  }

  async #info(call, side, request) {
    // Before the caller has our answer, only leg B has a dialog.
    if (call.state === "inviting") return reply(request, PENDING);
    const type = request.headers.get("content-type");
    const ok = () => reply(request, { status: 200, reason: "OK" });
    // A call that we answered has nowhere to send it, nor has one whose other
    // side has hung up while a transfer replaces it.
    const other = call.legs[otherSide(side)];
    if (!other || other.gone) return ok();
    try {
      const response = await within(
        this.sendOn(call, otherSide(side), "INFO", {
          body: request.body,
          headers: type ? { "Content-Type": type } : {},
        }),
        this.config.setupTimeoutMs,
      );
      if (response.ok) return ok();
      this.checkDialog(call, otherSide(side), response.status);
      return reply(request, failureResponse(response.status, response.reason));
    } catch (error) {
      return reply(request, attemptFailure(error));
    }
  }

  /** Connect the caller to `target` instead. See transfer() in call-media.js. */
  transfer(target) {
    const no = (status, reason) => Promise.resolve({ ok: false, status, reason });
    const call = this.call;
    if (!call || call.state === "ended") return no(481, "Call/Transaction Does Not Exist");
    // Passthrough media never comes here, so there is nothing to bridge.
    if (call.media === "passthrough") return no(501, "Not Implemented");
    if (call.state !== "active" || this.#transferring === call || this.#reinviting === call) {
      return no(PENDING.status, PENDING.reason);
    }
    this.#transferring = call;
    const result = transfer(this, call, target).finally(() => {
      if (this.#transferring === call) this.#transferring = null;
    });
    // The app need not wait for it.
    this.ctx.waitUntil(result);
    return result;
  }

  /** The caller never got our 2xx, such as after CANCEL. Does nothing twice. */
  abandon() {
    const call = this.call;
    console.log(`sip: abandon call=${this.ctx.id.name}`);
    if (!call || call.state === "ended" || call.state === "inviting") return;
    call.status = 487;
    call.answeredAt = null;
    this.end(call, { reason: "cancelled", bye: ["b", "c"] });
  }

  async alarm() {
    const call = this.call;
    if (!call) return;
    if (call.state === "ended") return this.#purge(call);
    const now = Date.now();
    for (const name of dueNames(call.deadlines, now)) {
      if (!this.alive(call)) return;
      if (name === "setup") this.end(call, { status: 408, reason: "setup timed out" });
      else if (name === "ack") this.end(call, { reason: "no ACK" });
      else if (name === "duration") this.end(call, { reason: "maximum duration" });
      else if (name === "lease") this.#renew(call, now);
      else if (name === "media-check") this.#checkMedia(call, now);
      // An overdue deadline that nothing moves would fire the alarm for ever.
      else delete call.deadlines[name];
    }
    if (this.alive(call)) await this.schedule(call);
  }

  // A restart, or the runtime, can take the media away without telling.
  #checkMedia(call, now) {
    if (!MEDIA[call.media].intact(call)) return this.end(call, { reason: "media_lost" });
    call.deadlines["media-check"] = now + this.config.mediaCheckMs;
    this.save(call);
  }

  // Delete an ended call once it has been kept long enough.
  async #purge(call) {
    // Not nextDue: a lease deadline that was added after the end never moves.
    const due = call.deadlines.purge;
    if (Date.now() < due) return this.ctx.storage.setAlarm(due);
    // In one turn, so that an INVITE finds either this call or none.
    this.#call = null;
    await this.ctx.storage.deleteAll();
  }

  #renew(call, now) {
    if (!call.leases.length) {
      delete call.deadlines.lease;
      return;
    }
    call.deadlines.lease = now + this.config.leaseRenewMs;
    this.save(call);
    for (const { trunk, id } of call.leases) {
      this.#background(
        call,
        `renew ${trunk}`,
        (async () => {
          const { ok } = await this.#trunk(trunk).renew(id);
          if (!ok) console.warn(`sip: call=${call.callId} lease of ${trunk} expired`);
        })(),
      );
    }
  }
}

export function createCall(configFn) {
  return class SipCall extends DurableObject {
    #engine = new CallEngine(this.ctx, this.env, configFn, this);

    /**
     * What to do with a call, `invite` being `{ uri, number, from, headers }`
     * with `from` as `{ kind: "user"|"trunk"|"anonymous", name }`. Override.
     * Returns `{ action: "reject", status, reason }`,
     * `{ action: "forward", targets, media }` or
     * `{ action: "answer", media, onMedia }`, where a target is
     * `{ uri, auth? }`, `{ user }` or `{ trunk, number }`. An anonymous caller
     * cannot use a trunk. A `{ uri }` or `{ user }` target at an address of a
     * trunk is not called: only `{ trunk }` reaches a carrier. The `auth` of a `{ uri }` target is not stored, so it
     * answers the challenge of the INVITE but none later in the dialog.
     *
     * A forward's `media` is "passthrough", the default, where RTP goes directly
     * between the two ends, or "anchor", where this node bridges it. An answer's
     * `media` is the options of createMediaSession(), and `onMedia(session,
     * call)` runs once the caller has acknowledged, with this object as `call`.
     *
     * A call moves to the next gateway after a 503 or a send error only. A
     * gateway that does not answer, or whose TCP port is closed, uses up the time of the call,
     * which gets 408; later calls try it last, as the health probes also
     * arrange.
     */
    async onInvite(invite) {
      return { action: "reject", status: 403, reason: "Forbidden" };
    }

    /** Called once when a call that reached onInvite or a trunk limit ends. Override. */
    async onCallEnd(cdr) {}

    sip(request) {
      return this.#engine.sip(request);
    }

    /**
     * Connect the caller of an anchored or answered call to `target`, a target
     * as above, in place of whom they talk to now, who is sent a BYE. Resolves
     * to `{ ok: true }`, or to `{ ok: false, status, reason }` with the call as
     * it was.
     */
    transfer(target) {
      return this.#engine.transfer(target);
    }

    abandon() {
      return this.#engine.abandon();
    }

    alarm() {
      return this.#engine.alarm();
    }
  };
}

// The media modes that end RTP on this node: an anchored forward, a call that we
// answer ourselves, and the transfer of either. `engine` is the CallEngine of
// call.js.
//
// Media sessions are live objects that are never stored. A restarted object has
// none for its stored call, which the "media-check" deadline then ends.
import { bridge, createMediaSession } from "celld:media";
import { callerUri, trunkRefused } from "./core/call.js";
import { within } from "./core/timers.js";

const SDP = "application/sdp";
const CODECS = ["pcmu", "pcma"];
const DETACH_TIMEOUT_MS = 1_000;
// Time for a frame to be sent, of up to 40 ms.
const PRIME_MS = 50;

const NOT_ACCEPTABLE = { status: 488, reason: "Not Acceptable Here" };
const UNAVAILABLE = { status: 503, reason: "Service Unavailable" };
const BAD_GATEWAY = { status: 502, reason: "Bad Gateway" };
const OVER = { status: 487, reason: "Request Terminated" };
const GONE = { status: 481, reason: "Call/Transaction Does Not Exist" };

// The stored object of a call, to what it holds while it is up.
const LIVE = new WeakMap();

function liveOf(call) {
  let live = LIVE.get(call);
  if (!live) {
    live = { sessions: new Set(), queues: new Set(), a: null, b: null, bridge: null };
    LIVE.set(call, live);
  }
  return live;
}

const log = (call, what, error) => console.warn(`sip: call=${call.callId} ${what}: ${error?.message}`);

/**
 * A new session of the call. Throws if the call is over by the time it is
 * there. A session of leg a or b that closes by itself ends the call.
 */
async function open(engine, call, options) {
  const live = liveOf(call);
  const session = await createMediaSession({ idleTimeoutMs: 0, ...options });
  if (live.closed || !engine.alive(call)) {
    await session.close();
    throw new Error("the call has ended");
  }
  live.sessions.add(session);
  let reason = "closed";
  session.addEventListener("close", (event) => (reason = event.reason));
  // Without waitUntil, nothing that the session reports later is delivered once
  // the request that opened it is over.
  engine.ctx.waitUntil(session.closed.then(() => {
    // Not ours to act on if we closed it, or if the runtime is taking the
    // object away, where the media check finds it.
    if (!live.sessions.delete(session) || reason === "cell_evicted") return;
    // One that a transfer has not put in place yet is for that transfer to miss.
    if (session !== live.a && session !== live.b) return;
    // Nor the media of a party that a transfer is replacing, unless it fails.
    if (session === live.replacing) return;
    if (engine.alive(call)) engine.end(call, { reason: `media closed: ${reason}` });
  }));
  return session;
}

function drop(engine, call, session) {
  if (!session || !liveOf(call).sessions.delete(session)) return;
  engine.ctx.waitUntil(session.close().catch((error) => log(call, "media close", error)));
}

// A passthrough bridge numbers what it sends from where the session's own
// sending stopped, and does not move that on. Sending a frame of silence brings
// it up to the clock, so that the next bridge does not take the timestamps back,
// which a phone would drop as late audio. The first frame, before the first
// bridge, starts that clock.
async function prime(session) {
  // An app that plays through this session has the only writer.
  if (session.writable.locked) return;
  const writer = session.writable.getWriter();
  try {
    await writer.write(silence(session));
  } finally {
    writer.releaseLock();
  }
}

/** One packet of silence, in the format that the session takes. */
function silence({ format, codec, ptimeMs, writeSampleRate }) {
  if (format === "encoded") {
    return new Uint8Array(ptimeMs * 8).fill(codec === "pcma" ? 0xd5 : 0xff);
  }
  const bytesPerSample = format === "pcm_f32le" ? 4 : 2;
  return new Uint8Array(writeSampleRate * ptimeMs / 1000 * bytesPerSample);
}

// Bridge legs a and b as they are now, without the bridge that there was.
async function rebridge(live) {
  const old = live.bridge;
  live.bridge = null;
  await old?.close();
  if (!live.b || live.closed) return;
  await Promise.all([live.a, live.b].map(prime));
  // A bridge stops the session's own sending, so let the frames leave first.
  await new Promise((resolve) => setTimeout(resolve, PRIME_MS));
  if (live.closed) return;
  const made = await bridge(live.a, live.b);
  if (live.closed) await made.close();
  else live.bridge = made;
}

/** Whether the call still has every session that it needs. */
function intact(call) {
  const live = LIVE.get(call);
  if (!live || live.closed || !live.sessions.has(live.a)) return false;
  if (call.media === "answer" || live.sessions.has(live.b)) return true;
  // A transfer can do without the party that it replaces.
  return Boolean(live.replacing) && live.b === live.replacing;
}

// Offer the callee the codec of the caller first, so that the bridge can pass
// packets through. An app that reads encoded frames cannot be transcoded to.
function offerOptions(a) {
  const codecs = a.format === "encoded"
    ? [a.codec]
    : [a.codec, ...CODECS.filter((codec) => codec !== a.codec)];
  // No SRTP: a plain phone refuses an RTP/SAVP offer.
  return { codecs, ptimeMs: a.ptimeMs, srtp: "disabled" };
}

// Answer the caller's offer with a new session, leg a: its SDP, or a refusal.
async function accept(engine, call, request, options) {
  let session;
  try {
    session = await open(engine, call, { srtp: "optional", ...options });
  } catch (error) {
    log(call, "media", error);
    return UNAVAILABLE;
  }
  liveOf(call).a = session;
  try {
    return { body: await session.acceptOffer(await request.text()), contentType: SDP };
  } catch (error) {
    log(call, "offer", error);
    return NOT_ACCEPTABLE;
  }
}

// A new offer from one side changes the session of that side only.
async function reinvite(engine, call, side, request) {
  if (!intact(call)) {
    engine.end(call, { reason: "media_lost" });
    return GONE;
  }
  const live = liveOf(call);
  const session = live[side];
  const { codec } = session;
  let body;
  try {
    body = await session.acceptOffer(await request.text());
  } catch (error) {
    log(call, "offer", error);
    return NOT_ACCEPTABLE;
  }
  if (!engine.alive(call)) return GONE;
  // A bridge keeps the codecs that it was made with; the addresses and the
  // direction it reads from the sessions.
  if (session.codec !== codec && live.bridge) {
    try {
      await rebridge(live);
    } catch (error) {
      log(call, "bridge", error);
      engine.end(call, { reason: "media failed" });
      return GONE;
    }
  }
  return { status: 200, reason: "OK", body, contentType: SDP };
}

function close(engine, call) {
  const live = liveOf(call);
  const { bridge: bridged, sessions } = live;
  live.closed = true;
  live.bridge = null;
  const all = [...sessions];
  sessions.clear();
  engine.ctx.waitUntil((async () => {
    await bridged?.close();
    await Promise.all(all.map((session) => session.close()));
  })().catch((error) => log(call, "media close", error)));
}

/** A forward whose RTP this node bridges between the two legs. */
export const anchor = {
  async offer(engine, call, request) {
    const answer = await accept(engine, call, request, { codecs: CODECS });
    if (answer.status) return answer;
    const live = liveOf(call);
    live.answerSdp = answer.body;
    try {
      live.b = await open(engine, call, offerOptions(live.a));
    } catch (error) {
      log(call, "media", error);
      return UNAVAILABLE;
    }
    return { body: live.b.createOffer(), contentType: SDP };
  },

  async answer(engine, call, response) {
    const live = liveOf(call);
    try {
      await live.b.applyAnswer(await response.text());
      await rebridge(live);
    } catch (error) {
      log(call, "answer", error);
      return BAD_GATEWAY;
    }
    return { body: live.answerSdp, contentType: SDP };
  },

  reinvite,
  close,
  intact,
};

/** A call that we answer: the app's onMedia has the one session. */
export const answer = {
  async accept(engine, call, request, { options, onMedia }) {
    const response = await accept(engine, call, request, options);
    if (response.status) return response;
    const live = liveOf(call);
    live.onMedia = onMedia;
    // A transfer stops the queues that the app plays through.
    const create = live.a.createOutputQueue.bind(live.a);
    live.a.createOutputQueue = (queueOptions) => {
      const queue = create(queueOptions);
      live.queues.add(queue);
      return queue;
    };
    return response;
  },

  /** Run onMedia, once the caller has our answer. */
  start(engine, call) {
    const live = liveOf(call);
    const { onMedia } = live;
    if (!onMedia) return;
    live.onMedia = null;
    engine.ctx.waitUntil(
      (async () => await onMedia(live.a, engine.hooks))()
        // Also what reading a session gives once a transfer has bridged it.
        .catch((error) => log(call, "onMedia", error)),
    );
  },

  reinvite,
  close,
  intact,
};

/**
 * Call `target` and, once it answers, bridge the caller to it in place of
 * whom they were talking to. Until then, and if it fails, the call is as it
 * was. Returns `{ ok: true }` or `{ ok: false, status, reason }`.
 */
export async function transfer(engine, call, target) {
  const no = (refusal) => ({ ok: false, status: refusal.status, reason: refusal.reason });
  if (!intact(call)) {
    engine.end(call, { reason: "media_lost" });
    return no(GONE);
  }
  if (trunkRefused(call.from, [target])) return no({ status: 403, reason: "Forbidden" });

  const live = liveOf(call);
  const config = engine.config;
  const leases = new Set(call.leases);
  let session;
  let done = false;
  live.replacing = live.b;
  try {
    session = await open(engine, call, offerOptions(live.a));
    const dialed = await engine.dial(call, [target], {
      offer: { body: session.createOffer(), contentType: SDP },
      from: callerUri(call.from, call.legs.a.dialog.remoteParty, config),
      hops: call.hops,
      deadline: Date.now() + config.setupTimeoutMs,
      // Leg c until it takes the place of leg b, so that ending the call, or a
      // restart, hangs it up.
      onAnswer: (leg) => {
        call.legs.c = leg;
        engine.save(call);
      },
    });
    if (!engine.alive(call)) return no(OVER);
    if (!dialed.leg) return no(dialed);
    try {
      await session.applyAnswer(await dialed.response.text());
    } catch (error) {
      log(call, "transfer answer", error);
      return no(BAD_GATEWAY);
    }
    if (!engine.alive(call) || !intact(call)) return no(OVER);
    if (!live.sessions.has(session)) return no(BAD_GATEWAY);
    const hungUp = { status: 480, reason: "Temporarily Unavailable" };
    if (dialed.leg.gone) return no(hungUp);

    // detach() waits for a write that another request may have to finish.
    await Promise.all(
      [...live.queues].map((queue) => within(queue.detach(), DETACH_TIMEOUT_MS).catch(() => {})),
    );
    live.queues.clear();
    if (!engine.alive(call)) return no(OVER);
    live.a.clearOutput();

    const before = live.b;
    live.b = session;
    let failure = null;
    try {
      await rebridge(live);
    } catch (error) {
      log(call, "transfer bridge", error);
      failure = { status: 500, reason: "Server Internal Error" };
    }
    if (!engine.alive(call)) return no(OVER);
    if (dialed.leg.gone) failure ??= hungUp;
    if (failure) {
      live.b = before;
      // With nothing left to bridge to, the call ends below.
      if (!call.legs.b?.gone && (!before || live.sessions.has(before))) {
        try {
          await rebridge(live);
        } catch (error) {
          log(call, "bridge", error);
          engine.end(call, { reason: "media failed" });
        }
      }
      return no(failure);
    }

    const old = call.legs.b;
    call.legs.b = call.legs.c;
    delete call.legs.c;
    call.media = "anchor";
    engine.save(call);
    done = true;
    if (old) engine.dropLeg(call, old);
    drop(engine, call, before);
    return { ok: true };
  } catch (error) {
    log(call, "transfer", error);
    return no(engine.alive(call) ? { status: 500, reason: "Server Internal Error" } : OVER);
  } finally {
    live.replacing = null;
    // Ending the call hangs up and closes everything itself.
    if (!done && engine.alive(call)) {
      drop(engine, call, session);
      if (call.legs.c) {
        engine.dropLeg(call, call.legs.c);
        delete call.legs.c;
        engine.save(call);
      }
      // Also the lease of a dial that threw.
      engine.releaseAllBut(call, leases);
      // The party that was to be replaced has left meanwhile.
      const old = call.legs.b;
      if (old && (old.gone || !live.sessions.has(live.b))) {
        engine.end(call, { reason: old.gone ? "callee hung up" : "media_lost" });
      }
    }
  }
}

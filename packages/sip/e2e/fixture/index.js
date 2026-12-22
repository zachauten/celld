// examples/sip-pbx, plus a user from outside the config, trunks and timings
// that a test can supply, an onInvite that a test can script, and an HTTP
// handler that lets a test call the Registrar and a Trunk as the Call object
// does, see what a Call object has stored, and transfer a call.
import { buildDigestAuthHeader } from "celld:sip";
import { config } from "../../../../examples/sip-pbx/config.js";
import { Call as ExampleCall } from "../../../../examples/sip-pbx/index.js";
import { defineSip } from "../../src/index.js";

// What an answered call does with its audio, by name, as a header cannot carry
// a function. "<name> <json>" passes the JSON to it.
const MEDIA_HANDLERS = {
  // Plays back what it hears, through a queue as an agent would.
  async echo(session) {
    const queue = session.createOutputQueue({
      onError: (error) => console.log(`e2e queue error ${error.message}`),
    });
    await session.readFrames((frame) => queue.enqueue(frame));
  },
  // Transfers at once, while something reads the session.
  async transfer(session, call, target) {
    const reading = MEDIA_HANDLERS.echo(session);
    console.log(`e2e transfer ${JSON.stringify(await call.transfer(target))}`);
    await reading;
  },
  // Transfers when the caller presses 0.
  async dtmf(session, call, target) {
    session.addEventListener("dtmf", async ({ digit }) => {
      if (digit === "0") {
        console.log(`e2e transfer ${JSON.stringify(await call.transfer(target))}`);
      }
    });
    await MEDIA_HANDLERS.echo(session);
  },
};

// A test knows the ports of its fake peers only when it runs, so it puts its
// trunks in .dev.vars.
const sip = defineSip((env) => ({
  ...config(env),
  ...(env.E2E_TRUNKS && { trunks: JSON.parse(env.E2E_TRUNKS) }),
  ...(env.E2E_CALL && JSON.parse(env.E2E_CALL)),
}));

export class Call extends sip.Call {
  // An X-Test-Action header is what to return; without one, as the example does,
  // but with passthrough media.
  async onInvite(invite) {
    const scripted = invite.headers.get("x-test-action");
    if (!scripted) {
      const action = await ExampleCall.prototype.onInvite.call(this, invite);
      return action.action === "forward" ? { ...action, media: "passthrough" } : action;
    }
    const seen = {
      from: invite.from,
      number: invite.number,
      uri: invite.uri,
      credentials: invite.headers.has("proxy-authorization"),
    };
    console.log(`e2e invite ${JSON.stringify(seen)}`);
    if (scripted === "throw") throw new Error("scripted failure");
    if (scripted === "hang") return new Promise(() => {});
    const action = JSON.parse(scripted);
    if (typeof action.onMedia === "string") {
      const [name, ...rest] = action.onMedia.split(" ");
      const argument = rest.length ? JSON.parse(rest.join(" ")) : undefined;
      action.onMedia = (session, call) => MEDIA_HANDLERS[name](session, call, argument);
    }
    return action;
  }

  async onCallEnd(cdr) {
    console.log(`e2e cdr ${JSON.stringify(cdr)} e2e-end`);
  }

  storedKeys() {
    return Array.from(this.ctx.storage.kv.list(), ([key]) => key);
  }
}

export class Registrar extends sip.Registrar {
  async getPassword(aor) {
    return aor.startsWith("carol@") ? "test-carol-password" : super.getPassword(aor);
  }
}

export class Trunk extends sip.Trunk {}

export default {
  sip: sip.router,
  scheduled: sip.scheduled,
  async fetch(request, env) {
    const { aor, trunk, call, method, args = [], ...rest } = await request.json();
    if (call) return Response.json(await env.CALLS.getByName(call)[method](...args) ?? null);
    if (trunk) {
      return Response.json(await env.TRUNKS.getByName(trunk)[method](...args) ?? null);
    }
    const registrar = env.REGISTRAR.getByName(aor);
    if (method === "lookup") return Response.json(await registrar.lookup());
    // Answer a challenge with celld's own client, then check it.
    const { challenge } = await registrar.authenticate({ method: rest.sipMethod, uri: rest.uri });
    const authorization = await buildDigestAuthHeader({
      challengeHeader: challenge,
      username: rest.username,
      password: rest.password,
      method: rest.sipMethod,
      uri: rest.uri,
    });
    const check = () =>
      registrar.authenticate({ method: rest.sipMethod, uri: rest.uri, authorization });
    return Response.json({ challenge, first: await check(), replay: await check() });
  },
};

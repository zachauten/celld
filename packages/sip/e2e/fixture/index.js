// examples/sip-pbx, plus a user from outside the config, trunks that a test can
// supply, and an HTTP handler that lets a test call the Registrar and a Trunk
// as the Call object will.
import { buildDigestAuthHeader } from "celld:sip";
import { config } from "../../../../examples/sip-pbx/config.js";
import example, { Call, Registrar as Base } from "../../../../examples/sip-pbx/index.js";
import { defineSip } from "../../src/index.js";

export { Call };

export class Registrar extends Base {
  async getPassword(aor) {
    return aor.startsWith("carol@") ? "test-carol-password" : super.getPassword(aor);
  }
}

// A test knows the ports of its fake gateways only when it runs, so it puts its
// trunks in .dev.vars.
const trunkSip = defineSip((env) => ({
  ...config(env),
  ...(env.E2E_TRUNKS && { trunks: JSON.parse(env.E2E_TRUNKS) }),
}));

export class Trunk extends trunkSip.Trunk {}

export default {
  ...example,
  scheduled: trunkSip.scheduled,
  async fetch(request, env) {
    const { aor, trunk, method, args = [], ...rest } = await request.json();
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

// examples/sip-pbx, plus a user from outside the config and an HTTP handler
// that lets a test call the Registrar as the Call object will.
import { buildDigestAuthHeader } from "celld:sip";
import example, { Call, Registrar as Base, Trunk } from "../../../../examples/sip-pbx/index.js";

export { Call, Trunk };

export class Registrar extends Base {
  async getPassword(aor) {
    return aor.startsWith("carol@") ? "test-carol-password" : super.getPassword(aor);
  }
}

export default {
  ...example,
  async fetch(request, env) {
    const { aor, method, ...rest } = await request.json();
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

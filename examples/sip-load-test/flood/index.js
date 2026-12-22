// Calls from trusted networks get through, and everyone else has to log in.
import { computeDigestHa1, createDigestAuthenticator } from "celld:sip";

const auth = createDigestAuthenticator({
  realm: "flood.test",
  secret: "only-for-the-flood-check",
  getHa1: ({ username, realm, algorithm }) =>
    username === "alice"
      ? computeDigestHa1({ username, realm, password: "wonderland", algorithm })
      : null,
});

export default {
  fetch() {
    return new Response("ok");
  },
  async sip(request) {
    // This one keeps no calls, so there is nothing to end.
    if (request.method === "BYE") return request.createResponse(200);
    const caller = await auth.verify(request, { allowTrusted: true });
    if (caller.via === "exempt") return;
    return caller.ok ? request.createResponse(200) : caller.response;
  },
};

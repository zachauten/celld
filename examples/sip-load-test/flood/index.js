// Calls from trusted networks get through, and everyone else has to log in.
export default {
  fetch() {
    return new Response("ok");
  },
  sip(request) {
    if (request.peer.trusted) return request.createResponse(200);
    return request.createResponse(401, "Unauthorized", {
      "WWW-Authenticate": 'Digest realm="flood.test", nonce="none", qop="auth"',
    });
  },
};

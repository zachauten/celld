import { SipRequest, SipResponse, send } from "celld:sip";

export class Registrar {
  constructor(state, env) {
    this.state = state;
    this.env = env;
  }

  // Handle inbound SIP requests forwarded to this Durable Object
  async sip(request) {
    if (request.method === "OPTIONS") {
      return request.createResponse(200, "OK", {
        Allow: "INVITE, ACK, CANCEL, OPTIONS, BYE, REGISTER",
      });
    }

    if (request.method === "REGISTER") {
      const to = request.headers.get("To") || "";
      const contact = request.headers.get("Contact") || "";
      const userMatch = to.match(/sip:([^@>]+)/);
      const user = userMatch ? userMatch[1] : "unknown";

      await this.state.storage.put(`user:${user}`, {
        user,
        contact,
        registeredAt: new Date().toISOString(),
      });

      return request.createResponse(200, "OK", {
        Contact: contact,
        Expires: "3600",
      });
    }

    if (request.method === "INVITE") {
      const to = request.headers.get("To") || "";
      const userMatch = to.match(/sip:([^@>]+)/);
      const user = userMatch ? userMatch[1] : null;

      if (!user) {
        return request.createResponse(400, "Bad Request");
      }

      const registration = await this.state.storage.get(`user:${user}`);
      if (!registration) {
        return request.createResponse(404, "Not Found");
      }

      // Return a 200 OK with dummy SDP answer
      const sdp = "v=0\r\no=celld 1 1 IN IP4 127.0.0.1\r\ns=Session\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\nm=audio 4000 RTP/AVP 0\r\n";
      return request.createResponse(200, "OK", {
        "Content-Type": "application/sdp",
      }, sdp);
    }

    return request.createResponse(405, "Method Not Allowed");
  }

  // HTTP inspection endpoint
  async fetch(request) {
    const list = await this.state.storage.list({ prefix: "user:" });
    const registrations = Object.fromEntries(list);
    return Response.json({
      service: "sip-registrar",
      registrations,
    });
  }
}

export default {
  // Entrypoint for inbound SIP traffic on UDP/TCP port 5060
  async sip(request, env, ctx) {
    const id = env.REGISTRAR.idFromName("global");
    const stub = env.REGISTRAR.get(id);
    return stub.sip(request);
  },

  // Entrypoint for HTTP management / status inspection
  async fetch(request, env, ctx) {
    const url = new URL(request.url);

    if (url.pathname === "/send-options") {
      const targetUri = url.searchParams.get("target") || "sip:127.0.0.1:5060";
      const req = new SipRequest("OPTIONS", targetUri);
      const res = await send(req);
      return Response.json({
        status: res.status,
        reason: res.reason,
      });
    }

    const id = env.REGISTRAR.idFromName("global");
    const stub = env.REGISTRAR.get(id);
    return stub.fetch(request);
  },
};

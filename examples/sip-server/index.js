import { admitCall } from "../sip-common/auth.js";

const ALLOW = "INVITE, ACK, CANCEL, OPTIONS, BYE, REGISTER";
const CONTACT = "<sip:uas@127.0.0.1:5060>";

const SDP_PAYLOAD = [
  "v=0",
  "o=celld 123456 123456 IN IP4 127.0.0.1",
  "s=SIP Call",
  "c=IN IP4 127.0.0.1",
  "t=0 0",
  "m=audio 6000 RTP/AVP 0",
  "a=rtpmap:0 PCMU/8000",
  "",
].join("\r\n");

export default {
  // Inbound SIP requests (UDP and TCP on port 5060)
  async sip(request, env, ctx) {
    // Answers OPTIONS and REGISTER, and refuses callers that did not log in.
    const door = await admitCall(request, env, ALLOW);
    if (!door.ok) return door.response;

    switch (request.method) {
      case "INVITE":
        return request.createResponse(200, "OK", {
          "Contact": CONTACT,
          "Content-Type": "application/sdp",
        }, SDP_PAYLOAD);
      case "ACK":
      case "CANCEL":
        // Neither takes a response from the application.
        return;
      case "BYE":
        return request.createResponse(200, "OK");
      default:
        return request.createResponse(405, "Method Not Allowed", { Allow: ALLOW });
    }
  },

  // HTTP entrypoint
  async fetch(request, env, ctx) {
    return new Response("SIP UAS Server is running. Send SIP calls (e.g. via sipp) to port 5060.\n");
  },
};

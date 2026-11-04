import { SipResponse } from "celld:sip";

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
    const method = request.method;
    const via = request.headers.get("Via");
    const from = request.headers.get("From");
    const callId = request.headers.get("Call-ID");
    const cseq = request.headers.get("CSeq");

    let to = request.headers.get("To") || "";
    if (!to.includes(";tag=")) {
      to += ";tag=celld-uas-tag";
    }

    if (method === "INVITE") {
      // Return 200 OK with SDP session description
      return new SipResponse(200, "OK", {
        "Via": via,
        "From": from,
        "To": to,
        "Call-ID": callId,
        "CSeq": cseq,
        "Contact": "<sip:uas@127.0.0.1:5060>",
        "Content-Type": "application/sdp",
      }, SDP_PAYLOAD);
    }

    if (method === "ACK") {
      // In SIP, 2xx ACK is an end-to-end acknowledgement that takes no response
      return;
    }

    if (method === "BYE") {
      // Confirm call termination
      return new SipResponse(200, "OK", {
        "Via": via,
        "From": from,
        "To": to,
        "Call-ID": callId,
        "CSeq": cseq,
        "Contact": "<sip:uas@127.0.0.1:5060>",
      });
    }

    if (method === "OPTIONS") {
      return new SipResponse(200, "OK", {
        "Via": via,
        "From": from,
        "To": to,
        "Call-ID": callId,
        "CSeq": cseq,
        "Allow": "INVITE, ACK, CANCEL, OPTIONS, BYE, REGISTER",
      });
    }

    if (method === "REGISTER") {
      return new SipResponse(200, "OK", {
        "Via": via,
        "From": from,
        "To": to,
        "Call-ID": callId,
        "CSeq": cseq,
        "Contact": request.headers.get("Contact") || "<sip:uas@127.0.0.1:5060>",
        "Expires": "3600",
      });
    }

    return new SipResponse(200, "OK", {
      "Via": via,
      "From": from,
      "To": to,
      "Call-ID": callId,
      "CSeq": cseq,
    });
  },

  // HTTP entrypoint
  async fetch(request, env, ctx) {
    return new Response("SIP UAS Server is running. Send SIP calls (e.g. via sipp) to port 5060.\n");
  },
};

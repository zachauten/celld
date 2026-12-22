// One side of a call: a SipDialog with a route set, whose state is a plain
// object that is persisted as part of the call. CSeq changes with each request,
// so every send saves.
import { send, SipDialog } from "celld:sip";
import { cseqNumber } from "./core/call.js";
import { contactTarget, contactValue, nextHop, routeSet } from "./core/dialog.js";

export class Dialog {
  /** `state` is changed in place, so that one object holds the CSeq of a leg. */
  constructor(state) {
    this.state = state;
  }

  /** Our side of an inbound INVITE that we answer with the To value `to`. */
  static incoming(request, to, { contactHost }) {
    const routes = routeSet(request.headers.getAll("record-route"));
    const hop = nextHop(routes);
    const from = request.headers.get("from");
    return new Dialog({
      callId: request.callId,
      localParty: to,
      remoteParty: from,
      remoteTarget: contactTarget(request.headers.get("contact")) ??
        contactTarget(from) ?? request.uri,
      // Where the INVITE came from, which a NAT needs.
      destination: hop?.destination ?? request.remoteAddress,
      transport: hop?.transport ?? request.transport,
      localCSeq: 0,
      inviteCSeq: cseqNumber(request.cseq),
      contactHost,
      routes,
    });
  }

  /** Our side of an INVITE that we sent to `destination` and that got a 2xx. */
  static answered(invite, response, { destination, transport, contactHost }) {
    const routes = routeSet(response.headers.getAll("record-route"), { reversed: true });
    const hop = nextHop(routes);
    const cseq = cseqNumber(response.headers.get("cseq")) || 1;
    return new Dialog({
      callId: invite.callId,
      localParty: invite.headers.get("from"),
      remoteParty: response.headers.get("to") ?? invite.headers.get("to"),
      remoteTarget: contactTarget(response.headers.get("contact")) ?? invite.uri,
      destination: hop?.destination ?? destination,
      transport: hop?.transport ?? transport,
      localCSeq: cseq,
      inviteCSeq: cseq,
      contactHost,
      routes,
    });
  }

  /** A target refresh: the Contact of a re-INVITE or of its 2xx. */
  refresh(contact) {
    const target = contactTarget(contact);
    if (target) this.state.remoteTarget = target;
  }

  /**
   * Send a request in the dialog. `save` is called after each change of state,
   * the first time before anything is awaited.
   */
  async send(method, { body, headers, auth, save } = {}) {
    const { state } = this;
    const dialog = new SipDialog(state);
    const request = dialog.createRequest(method, {
      body,
      headers: {
        ...headers,
        // One header, since createRequest sets rather than appends.
        ...(state.routes.length && { Route: state.routes.join(", ") }),
        ...(method === "INVITE" && {
          Contact: contactValue(state.contactHost, state.transport),
        }),
      },
    });
    state.localCSeq = dialog.localCSeq;
    state.inviteCSeq = dialog.inviteCSeq;
    const credentials = method === "ACK" ? undefined : auth;
    // send() adds one to answer a challenge, so two numbers are used up, and a
    // retry that fails does not say so.
    if (credentials) state.localCSeq += 1;
    save?.();
    const response = await send(request, {
      destination: state.destination,
      transport: state.transport,
      auth: credentials,
    });
    const used = cseqNumber(response.headers.get("cseq"));
    if (method === "INVITE" && used > state.inviteCSeq) {
      state.inviteCSeq = used;
      save?.();
    }
    return response;
  }
}

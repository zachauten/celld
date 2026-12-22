// One side of a call: a SipDialog with a route set, whose state is a plain
// object that is persisted as part of the call. CSeq changes with each request,
// so every send saves.
import { send, SipDialog } from "celld:sip";
import { cseqNumber } from "./core/call.js";
import { contactTarget, contactValue, nextHop, routeSet, targetHop } from "./core/dialog.js";
import { tagOf } from "./core/headers.js";

export class Dialog {
  /** `state` is changed in place, so that one object holds the CSeq of a leg. */
  constructor(state) {
    this.state = state;
  }

  /**
   * Our side of an inbound INVITE that we answer with the To value `to`, from
   * the trunk `trunk` or from no trunk.
   */
  static incoming(request, to, { contactHost, trunk }) {
    const routes = routeSet(request.headers.getAll("record-route"));
    // Only a carrier's routes choose where we send. Anyone else's could name any
    // host, such as one that resolves to a carrier.
    const hop = trunk ? nextHop(routes) : null;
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
      // The trunk's credentials go to its own addresses only, as a forged
      // source can come with any route.
      ownOnly: true,
    });
  }

  /**
   * Our side of an INVITE that we sent to `destination` and that got a 2xx.
   * `trunk` is the trunk that it went to, if any, and `mayFollow(uri)` whether
   * that leg may move its destination to a URI.
   */
  static answered(invite, response, options) {
    const { destination, transport, contactHost, trunk, mayFollow } = options;
    const routes = routeSet(response.headers.getAll("record-route"), { reversed: true });
    const contact = contactTarget(response.headers.get("contact"));
    // A carrier without a route set can want the requests at its Contact, such
    // as another of its SBCs. Anyone else gets them where we sent the INVITE.
    const follow = Boolean(trunk) && !routes.length;
    let hop = null;
    if (trunk) hop = nextHop(routes);
    if (follow && contact && mayFollow(contact)) hop = targetHop(contact, transport);
    const cseq = cseqNumber(response.headers.get("cseq")) || 1;
    return new Dialog({
      callId: invite.callId,
      localParty: invite.headers.get("from"),
      remoteParty: response.headers.get("to") ?? invite.headers.get("to"),
      remoteTarget: contact ?? invite.uri,
      destination: hop?.destination ?? destination,
      transport: hop?.transport ?? transport,
      localCSeq: cseq,
      inviteCSeq: cseq,
      contactHost,
      routes,
      follow,
      ownOnly: follow,
    });
  }

  /** A target refresh: the Contact of a re-INVITE or of its 2xx. */
  refresh(contact, { mayUse, mayFollow }) {
    const target = contactTarget(contact);
    if (!target || !mayUse(target)) return;
    this.state.remoteTarget = target;
    if (this.state.follow && mayFollow(target)) {
      Object.assign(this.state, targetHop(target, this.state.transport));
    }
  }

  /**
   * Send a request in the dialog. `save` is called after each change of state,
   * the first time before anything is awaited.
   */
  async send(method, { body, headers, auth, save } = {}) {
    const { state } = this;
    // A request without both tags is not in a dialog: it starts a new call.
    if (!tagOf(state.localParty) || !tagOf(state.remoteParty)) {
      throw new Error("the dialog lacks a tag");
    }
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
    const options = {
      destination: state.destination,
      transport: state.transport,
      auth: credentials,
    };
    // The same request again, for an ACK that may be lost.
    this.again = () => send(request, options);
    const response = await this.again();
    const used = cseqNumber(response.headers.get("cseq"));
    if (method === "INVITE" && used > state.inviteCSeq) {
      state.inviteCSeq = used;
      save?.();
    }
    return response;
  }
}

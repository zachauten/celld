import { defineSip } from "../../packages/sip/src/index.js";
import { config } from "./config.js";

const sip = defineSip(config);

export class Call extends sip.Call {
  async onInvite(invite) {
    // Anyone on the network can send an INVITE, so only our users and our
    // carrier may ring a phone.
    if (invite.from.kind === "anonymous") return { action: "reject", status: 403 };
    // Dial "echo" to hear yourself.
    if (invite.number === "echo") {
      return {
        action: "answer",
        // The frames as they came, so nothing is transcoded.
        media: { format: "encoded" },
        onMedia: async (session) => await session.readable.pipeTo(session.writable),
      };
    }
    return {
      action: "forward",
      // RTP goes through this node, so that the call can be transferred and the
      // phones need not reach each other.
      media: "anchor",
      targets: [{ user: invite.number }],
    };
  }

  async onCallEnd(cdr) {
    console.log(`call ended: ${JSON.stringify(cdr)}`);
  }
}

export const Registrar = sip.Registrar;
export const Trunk = sip.Trunk;
export default { sip: sip.router, scheduled: sip.scheduled };

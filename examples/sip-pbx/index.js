import { defineSip } from "../../packages/sip/src/index.js";
import { config } from "./config.js";

const sip = defineSip(config);

export class Call extends sip.Call {
  async onInvite(invite) {
    // Anyone on the network can send an INVITE, so only our users and our
    // carrier may ring a phone.
    if (invite.from.kind === "anonymous") return { action: "reject", status: 403 };
    return {
      action: "forward",
      media: "passthrough",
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

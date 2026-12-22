import { defineSip } from "../../packages/sip/src/index.js";
import { config } from "./config.js";

const sip = defineSip(config);

export class Call extends sip.Call {
  async onInvite(invite) {
    return {
      action: "forward",
      media: "anchor",
      targets: [{ user: invite.number }],
    };
  }

  async onCallEnd(cdr) {}
}

export const Registrar = sip.Registrar;
export const Trunk = sip.Trunk;
export default { sip: sip.router, scheduled: sip.scheduled };

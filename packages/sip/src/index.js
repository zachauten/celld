// The SIP Durable Object library. Call is still a stub: it answers 200 and names
// the object, so that the end-to-end tests can see which path a request took.
import { DurableObject } from "cloudflare:workers";
import { SipUri } from "celld:sip";
import { createRegistrar } from "./registrar.js";
import { createRouter, createScheduled } from "./router.js";
import { createTrunk } from "./trunk.js";

export function defineSip(configFn) {
  // The exported name, not the class name, registers a Durable Object class,
  // so the names here are deliberately different from the exports.
  class SipCall extends DurableObject {
    async sip(request) {
      // Smoke-test hook: gives the caller time to CANCEL before the answer.
      if (SipUri.parse(request.uri)?.user === "delay") {
        await new Promise((resolve) => setTimeout(resolve, 1000));
      }
      return stubResponse(request, this.ctx);
    }

    async abandon() {
      console.log(`sip: abandon call=${this.ctx.id.name}`);
    }
  }

  return {
    Call: SipCall,
    Registrar: createRegistrar(configFn),
    Trunk: createTrunk(configFn),
    router: createRouter(configFn),
    scheduled: createScheduled(configFn),
  };
}

function stubResponse(request, ctx) {
  return request.createResponse(200, "OK", {
    "X-Sip-Do": "Call",
    "X-Sip-Do-Name": ctx.id.name,
  });
}

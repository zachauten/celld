// Skeleton of the SIP Durable Object library. The classes are stubs that
// answer 200 and name the class that answered, so that the end-to-end tests
// can see which path a request took.
import { DurableObject } from "cloudflare:workers";
import { SipUri } from "celld:sip";
import { createRouter } from "./router.js";

export function defineSip(configFn) {
  // The exported name, not the class name, registers a Durable Object class,
  // so the names here are deliberately different from the exports.
  class SipCall extends DurableObject {
    async sip(request) {
      // Smoke-test hook: gives the caller time to CANCEL before the answer.
      if (SipUri.parse(request.uri)?.user === "delay") {
        await new Promise((resolve) => setTimeout(resolve, 1000));
      }
      return stubResponse(request, "Call", this.ctx);
    }

    async abandon() {
      console.log(`sip: abandon call=${this.ctx.id.name}`);
    }
  }

  class SipRegistrar extends DurableObject {
    async sip(request) {
      return stubResponse(request, "Registrar", this.ctx);
    }
  }

  class SipTrunk extends DurableObject {}

  async function scheduled() {}

  return {
    Call: SipCall,
    Registrar: SipRegistrar,
    Trunk: SipTrunk,
    router: createRouter(configFn),
    scheduled,
  };
}

function stubResponse(request, className, ctx) {
  return request.createResponse(200, "OK", {
    "X-Sip-Do": className,
    "X-Sip-Do-Name": ctx.id.name,
  });
}

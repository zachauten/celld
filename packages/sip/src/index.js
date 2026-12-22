// Skeleton of the SIP Durable Object library. The classes are stubs that
// answer 200 and name the class that answered, so that the end-to-end tests
// can see which path a request took.
import { DurableObject } from "cloudflare:workers";
import { SipUri } from "celld:sip";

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
  }

  class SipRegistrar extends DurableObject {
    async sip(request) {
      return stubResponse(request, "Registrar", this.ctx);
    }
  }

  class SipTrunk extends DurableObject {}

  // A Durable Object never calls respond(): transaction ids are local to the
  // node that received the request, so only the Worker sends responses.
  async function router(request, env) {
    if (request.method === "REGISTER") {
      const user = SipUri.parse(request.headers.get("To"))?.user;
      const aor = `${user}@${configFn(env).domain}`;
      return env.REGISTRAR.getByName(aor).sip(request);
    }

    const response = await env.CALLS.getByName(request.callId).sip(request);
    if (!response || request.method === "ACK") return;
    try {
      await request.respond(response);
    } catch (error) {
      // Rejects when the transaction is already final, such as after CANCEL.
      console.warn(
        `sip: respond failed: method=${request.method} ` +
          `call-id=${request.callId}: ${error.message}`,
      );
    }
  }

  async function scheduled() {}

  return {
    Call: SipCall,
    Registrar: SipRegistrar,
    Trunk: SipTrunk,
    router,
    scheduled,
  };
}

function stubResponse(request, className, ctx) {
  return request.createResponse(200, "OK", {
    "X-Sip-Do": className,
    "X-Sip-Do-Name": ctx.id.name,
  });
}

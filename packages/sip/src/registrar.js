// The Registrar Durable Object, one per address of record: it authenticates
// that user and keeps their contacts. It never calls respond(), which the
// Worker does with what sip() returns.
import { DurableObject } from "cloudflare:workers";
import { activeBindings, applyRegister, contactValues } from "./core/bindings.js";
import { mayReach } from "./core/dialog.js";
import { createAuthenticator } from "./core/digest.js";
import { parseNameAddr, splitList } from "./core/headers.js";
import { matchSource } from "./core/net.js";
import { nextDue } from "./core/timers.js";

const BINDINGS = "bindings";
const encoder = new TextEncoder();

const hex = (bytes) =>
  Array.from(new Uint8Array(bytes), (byte) => byte.toString(16).padStart(2, "0")).join("");

const md5 = async (text) => hex(await crypto.subtle.digest("MD5", encoder.encode(text)));

async function hmac(secret, text) {
  const key = await crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign"],
  );
  return hex(await crypto.subtle.sign("HMAC", key, encoder.encode(text)));
}

const random = () => hex(crypto.getRandomValues(new Uint8Array(16)));

// Whether a REGISTER would bind its user to an address of a trunk.
function atTrunk(request, trunks = []) {
  const contacts = request.headers.getAll("contact")
    .flatMap(splitList)
    // "*" removes, and what cannot be read is 400.
    .map((value) => parseNameAddr(value)?.uri)
    .filter(Boolean);
  if (!contacts.length) return false;
  const { remoteAddress: destination, transport } = request;
  const anyPort = transport === "tcp";
  return trunks.some(({ sources }) => matchSource(destination, sources, { anyPort })) ||
    !contacts.every((remoteTarget) => mayReach({ destination, remoteTarget }, trunks));
}

export function createRegistrar(configFn) {
  return class SipRegistrar extends DurableObject {
    // In memory only, so a restart makes every earlier nonce stale.
    #authenticator = createAuthenticator({ md5, hmac, random, now: Date.now });

    /** The password of `aor` (`user@domain`), or undefined. Override for a user store. */
    getPassword(aor) {
      const { users } = configFn(this.env);
      const user = aor.slice(0, aor.lastIndexOf("@"));
      // Not `users[user]` alone: the caller chooses the name, and "toString" is one.
      return users && Object.hasOwn(users, user) ? users[user] : undefined;
    }

    /**
     * Check that a request comes from this object's user. `uri` is the request
     * URI as received, and `authorization` the value or values of its
     * Authorization or Proxy-Authorization header. Pass `request.remoteAddress`
     * as `source`: after 10 failed passwords in a minute from one address,
     * that address gets 403 without a check, until the failures are a minute
     * old. A sender who forges it can lock that address out.
     *
     * Returns `{ ok: true, username }`, or `{ ok: false, challenge, stale }`,
     * where `challenge` is the value for WWW-Authenticate with a 401 or for
     * Proxy-Authenticate with a 407, or `{ ok: false, status, reason }`.
     */
    async authenticate({ method, uri, authorization, source }) {
      const { domain, nonceSecret } = configFn(this.env);
      if (!nonceSecret) console.error("sip: config has no nonceSecret");
      const result = await this.#authenticator.authenticate({
        method,
        uri,
        authorization,
        source,
        realm: domain,
        secret: nonceSecret,
        aor: this.ctx.id.name,
        getPassword: (aor) => this.getPassword(aor),
      });
      if (result.status === 403) {
        console.warn(
          `sip: authentication failed aor=${this.ctx.id.name} source=${source ?? "unknown"}`,
        );
      }
      return result;
    }

    /** The contacts to call, best first, as `{ uri, destination, transport }`. */
    lookup() {
      return activeBindings(this.#bindings(), Date.now())
        .map(({ uri, destination, transport }) => ({ uri, destination, transport }));
    }

    /** Answer a REGISTER. */
    async sip(request) {
      if (request.method !== "REGISTER") {
        return request.createResponse(405, "Method Not Allowed", { Allow: "REGISTER" });
      }
      const auth = await this.authenticate({
        method: request.method,
        uri: request.uri,
        authorization: request.headers.getAll("authorization"),
        source: request.remoteAddress,
      });
      if (auth.challenge) {
        return request.createResponse(401, "Unauthorized", { "WWW-Authenticate": auth.challenge });
      }
      if (!auth.ok) return request.createResponse(auth.status, auth.reason);

      const { trunks, minExpires, maxExpires } = configFn(this.env);
      // A binding at a carrier would make a call to this user a call to it.
      if (atTrunk(request, trunks)) {
        console.warn(`sip: refused a binding at a trunk aor=${this.ctx.id.name}`);
        return request.createResponse(403, "Forbidden");
      }

      const now = Date.now();
      // No await from this read to the write, so that no update is lost.
      const result = applyRegister(this.#bindings(), {
        contacts: request.headers.getAll("contact"),
        expires: request.headers.get("expires"),
        callId: request.callId,
        cseq: request.cseq,
        destination: request.remoteAddress,
        transport: request.transport,
        now,
        minExpires,
        maxExpires,
      });
      if (result.status) {
        return request.createResponse(result.status, result.reason, result.headers);
      }
      if (result.changed) await this.#save(result.bindings);
      const contacts = contactValues(result.bindings, now);
      return request.createResponse(200, "OK", contacts.length ? { Contact: contacts } : {});
    }

    async alarm() {
      const stored = this.#bindings();
      const live = activeBindings(stored, Date.now());
      const expired = stored.length - live.length;
      if (expired) console.log(`sip: expired aor=${this.ctx.id.name} contacts=${expired}`);
      // Also when nothing expired: set the alarm again.
      await this.#save(stored.filter(({ uri }) => live.some((binding) => binding.uri === uri)));
    }

    #bindings() {
      return this.ctx.storage.kv.get(BINDINGS) ?? [];
    }

    // Write the bindings, and set the one alarm for the first of them to expire.
    async #save(bindings) {
      if (bindings.length) this.ctx.storage.kv.put(BINDINGS, bindings);
      else this.ctx.storage.kv.delete(BINDINGS);
      const due = nextDue(Object.fromEntries(bindings.map((b) => [b.uri, b.expiresAt])));
      if (due === null) await this.ctx.storage.deleteAlarm();
      else await this.ctx.storage.setAlarm(due);
    }
  };
}

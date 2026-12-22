// The Trunk Durable Object, one per trunk, named after it: it limits the calls
// on a carrier trunk, watches its gateways and registers with the carrier.
// Config, with the credentials, is read from `env` on each use; storage holds
// runtime state only.
import { send, SipRequest } from "celld:sip";
import { DurableObject } from "cloudflare:workers";
import {
  applyOutcome,
  gatewaysOf,
  hostPort,
  orderGateways,
  probeOutcome,
  stateOf,
  uriHost,
} from "./core/gateways.js";
import { DEFAULT_LEASE_TTL_MS, Leases } from "./core/leases.js";
import {
  grantedExpiry,
  raisedExpiry,
  refreshDelay,
  registerContact,
  retryDelay,
} from "./core/registration.js";
import { dueNames, nextDue, reconcile, within } from "./core/timers.js";

// A trunk config can set any of these.
const DEFAULTS = {
  leaseTtlMs: DEFAULT_LEASE_TTL_MS,
  probeIntervalMs: 30_000,
  probeTimeoutMs: 5_000,
  registerTimeoutMs: 10_000,
  registerRetryMs: 5_000,
  registerRetryMaxMs: 300_000,
};
const DEFAULT_REGISTER_EXPIRES = 300;
const REFUSALS = { channels: "Channel Limit Reached", cps: "Call Rate Limit Reached" };

const random = () =>
  Array.from(crypto.getRandomValues(new Uint8Array(12)), (b) => b.toString(16).padStart(2, "0"))
    .join("");

function request(method, uri, { from, fromTag, to, callId, cseq, headers }) {
  return new SipRequest(method, uri, {
    headers: {
      From: `<${from}>;tag=${fromTag}`,
      To: `<${to}>`,
      "Call-ID": callId,
      CSeq: `${cseq} ${method}`,
      "Max-Forwards": "70",
      ...headers,
    },
  });
}

export function createTrunk(configFn) {
  return class SipTrunk extends DurableObject {
    #leases;

    constructor(ctx, env) {
      super(ctx, env);
      this.#leases = new Leases(ctx.storage.sql);
    }

    /** Start the probes and the registration. Does nothing if they run already. */
    async ensureStarted() {
      const trunk = this.#trunk();
      if (trunk) await this.#schedule(trunk);
    }

    /**
     * Take a channel for a call, `direction` being "inbound" or "outbound".
     * Returns `{ ok: true, gateways }`, best first, as
     * `{ key, host, port, transport }`, or `{ ok: false, status, reason }`.
     * The lease lasts 90 seconds unless it is renewed or released.
     */
    async acquire(leaseId, { direction = "outbound" } = {}) {
      const trunk = this.#trunk();
      if (!trunk) return { ok: false, status: 404, reason: "Unknown Trunk" };
      const gateways = orderGateways(gatewaysOf(trunk), this.#health());
      if (direction !== "inbound" && !gateways.length) {
        return { ok: false, status: 503, reason: "No Gateways" };
      }
      const refused = this.#leases.acquire(leaseId, Date.now(), {
        maxChannels: trunk.maxChannels,
        maxCps: trunk.maxCps,
        ttlMs: trunk.leaseTtlMs,
      });
      if (refused) return { ok: false, status: 503, reason: REFUSALS[refused] };
      await this.#schedule(trunk);
      return { ok: true, gateways };
    }

    /** Keep a lease. `{ ok: false }` if it has expired or was released. */
    renew(leaseId) {
      return { ok: this.#leases.renew(leaseId, Date.now(), this.#trunk()?.leaseTtlMs) };
    }

    release(leaseId) {
      this.#leases.release(leaseId);
    }

    /** What a call learned about a gateway: "ok", "fail" or "suspect". */
    report(gatewayKey, outcome) {
      const trunk = this.#trunk();
      if (trunk && gatewaysOf(trunk).some(({ key }) => key === gatewayKey)) {
        this.#apply(gatewayKey, outcome);
      }
    }

    /** The trunk's state, or null if it is not configured. */
    status() {
      const trunk = this.#trunk();
      if (!trunk) return null;
      const now = Date.now();
      const health = this.#health();
      const registration = this.ctx.storage.kv.get("registration");
      return {
        name: trunk.name,
        channels: this.#leases.count(now),
        maxChannels: trunk.maxChannels ?? null,
        maxCps: trunk.maxCps ?? null,
        gateways: orderGateways(gatewaysOf(trunk), health).map((gateway) => ({
          ...gateway,
          state: stateOf(health[gateway.key]),
          failures: health[gateway.key]?.failures ?? 0,
        })),
        registration: trunk.register
          ? {
            registered: (registration?.expiresAt ?? 0) > now,
            expiresAt: registration?.expiresAt ?? 0,
            status: registration?.status ?? null,
            failures: registration?.failures ?? 0,
          }
          : null,
      };
    }

    async alarm() {
      const trunk = this.#trunk();
      // Gone from the config: leave no alarm behind.
      if (!trunk) {
        this.ctx.storage.kv.delete("deadlines");
        return;
      }
      // An alarm that throws is retried only a few times, so log instead.
      const failed = (error) =>
        console.error(`sip: trunk=${trunk.name} alarm: ${error?.message}`);
      try {
        const now = Date.now();
        const deadlines = this.#deadlines(trunk, now);
        const due = dueNames(deadlines, now);
        // Set the next alarm before any network I/O, so that an event that dies
        // there does not end the schedule.
        for (const name of due) {
          deadlines[name] = now + (name === "probe"
            ? trunk.probeIntervalMs
            : trunk.registerTimeoutMs + trunk.registerRetryMs);
        }
        await this.#schedule(trunk, deadlines);
        await Promise.all(due.map((name) =>
          (name === "probe" ? this.#probe(trunk) : this.#register(trunk)).catch(failed)
        ));
      } catch (error) {
        failed(error);
      }
      // Read again: a job moves its own deadline.
      await this.#schedule(trunk);
    }

    #trunk() {
      const { trunks, contactHost } = configFn(this.env);
      // The object is named after its trunk.
      const trunk = trunks?.find(({ name }) => name === this.ctx.id.name);
      return trunk && { ...DEFAULTS, ...trunk, contactHost };
    }

    // The stored deadlines, with those that the config now asks for.
    #deadlines(trunk, now) {
      const names = trunk.gateways?.length
        ? ["probe", ...(trunk.register ? ["register"] : [])]
        : [];
      return reconcile(this.ctx.storage.kv.get("deadlines") ?? {}, names, now);
    }

    // Store the deadlines and set the one alarm for the first of them. An
    // existing deadline is never put off.
    async #schedule(trunk, deadlines = this.#deadlines(trunk, Date.now())) {
      this.ctx.storage.kv.put("deadlines", deadlines);
      const due = nextDue(deadlines);
      if (due === null) await this.ctx.storage.deleteAlarm();
      else if (await this.ctx.storage.getAlarm() !== due) await this.ctx.storage.setAlarm(due);
    }

    #health() {
      return this.ctx.storage.kv.get("health") ?? {};
    }

    #apply(key, outcome) {
      const health = this.#health();
      const before = health[key];
      const entry = applyOutcome(before, outcome);
      const unchanged = entry.failures === (before?.failures ?? 0) &&
        entry.suspect === (before?.suspect ?? false);
      if (unchanged) return;
      this.ctx.storage.kv.put("health", { ...health, [key]: entry });
      if (stateOf(entry) !== stateOf(before)) {
        console.log(`sip: trunk=${this.ctx.id.name} gateway=${key} state=${stateOf(entry)}`);
      }
    }

    // OPTIONS to every gateway.
    async #probe(trunk) {
      await Promise.all(gatewaysOf(trunk).map(async (gateway) => {
        const uri = `sip:${uriHost(gateway)}`;
        const options = request("OPTIONS", uri, {
          from: `sip:ping@${trunk.contactHost}`,
          fromTag: random(),
          to: uri,
          callId: `${random()}@${trunk.contactHost}`,
          cseq: 1,
        });
        let outcome;
        try {
          const sent = send(options, {
            destination: hostPort(gateway),
            transport: gateway.transport,
          });
          outcome = probeOutcome((await within(sent, trunk.probeTimeoutMs)).status);
        } catch {
          outcome = "fail";
        }
        this.#apply(gateway.key, outcome);
      }));
    }

    // REGISTER with the best gateway, and set when to do it again.
    async #register(trunk) {
      const { user, expires: configured = DEFAULT_REGISTER_EXPIRES } = trunk.register;
      const [gateway] = orderGateways(gatewaysOf(trunk), this.#health());
      const { kv } = this.ctx.storage;
      // One Call-ID for every REGISTER, with a CSeq that only goes up.
      const state = kv.get("registration") ??
        { callId: `${random()}@${trunk.contactHost}`, tag: random(), cseq: 0 };
      const cseq = (state.cseq ?? 0) + 1;
      // send() adds one to answer a challenge, so two numbers are used up.
      kv.put("registration", { ...state, cseq: cseq + 1 });
      // What a 423 has asked for stays, or every refresh would be refused first.
      const expires = Math.max(configured, state.minExpires ?? 0);

      const aor = `sip:${user}@${uriHost(gateway)}`;
      const contact = registerContact({
        user,
        contactHost: trunk.contactHost,
        transport: gateway.transport,
      });
      const register = request("REGISTER", `sip:${uriHost(gateway)}`, {
        from: aor,
        fromTag: state.tag,
        to: aor,
        callId: state.callId,
        cseq,
        headers: { Contact: `<${contact}>`, Expires: String(expires) },
      });
      let status = null;
      let granted = 0;
      let minExpires;
      try {
        const sent = send(register, {
          destination: hostPort(gateway),
          transport: gateway.transport,
          auth: trunk.auth,
        });
        const response = await within(sent, trunk.registerTimeoutMs);
        status = response.status;
        if (status === 423) {
          minExpires = raisedExpiry(response.headers.get("min-expires"), expires);
        }
        if (response.ok) {
          granted = grantedExpiry({
            contacts: response.headers.getAll("contact"),
            expires: response.headers.get("expires"),
            contact,
            requested: expires,
          });
        }
      } catch {
        // No answer: status stays null.
      }

      const now = Date.now();
      const latest = kv.get("registration");
      const failures = granted > 0 ? 0 : (latest.failures ?? 0) + 1;
      const delay = granted > 0
        ? refreshDelay(granted)
        : retryDelay(failures, trunk.registerRetryMs, trunk.registerRetryMaxMs);
      kv.put("registration", {
        ...latest,
        status,
        failures,
        ...(minExpires && { minExpires }),
        // A failed refresh does not end the registration that is still running.
        expiresAt: granted > 0 ? now + granted * 1000 : latest.expiresAt ?? 0,
      });
      kv.put("deadlines", { ...kv.get("deadlines"), register: now + delay });
      if (failures) {
        console.warn(
          `sip: trunk=${trunk.name} register failed status=${status ?? "none"} retry=${delay}ms`,
        );
      }
    }
  };
}

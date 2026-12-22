// A trunk's gateways, and their health. A health entry is
// { failures, suspect }, and a missing one is a healthy gateway.

const DOWN_AFTER = 2;
const RANK = { healthy: 0, suspect: 1, down: 2 };

/** The gateways of a trunk config, as `{ key, host, port, transport }`. */
export function gatewaysOf({ gateways = [] }) {
  // Field by field: these go to callers, and config can hold anything.
  return gateways.map(({ host, port = 5060, transport = "udp" }) => {
    const protocol = transport.toLowerCase();
    return { key: `${host}:${port}/${protocol}`, host, port, transport: protocol };
  });
}

const bracketed = (host) => host.includes(":") && !host.startsWith("[") ? `[${host}]` : host;

/** `host:port`, as send() takes a destination. */
export const hostPort = ({ host, port }) => `${bracketed(host)}:${port}`;

/** The host part of a SIP URI for this gateway: the port only if it is unusual. */
export const uriHost = (gateway) =>
  gateway.port === 5060 ? bracketed(gateway.host) : hostPort(gateway);

/** "healthy", "suspect" or "down". */
export function stateOf(entry) {
  if (entry?.failures >= DOWN_AFTER) return "down";
  return entry?.failures || entry?.suspect ? "suspect" : "healthy";
}

/** The entry after "ok", "fail" or "suspect". Anything else changes nothing. */
export function applyOutcome(entry = { failures: 0, suspect: false }, outcome) {
  if (outcome === "ok") return { failures: 0, suspect: false };
  if (outcome === "fail") {
    return { ...entry, failures: Math.min(entry.failures + 1, DOWN_AFTER) };
  }
  if (outcome === "suspect") return { ...entry, suspect: true };
  return entry;
}

/** Healthy first, then suspect, then down, keeping config order within each. */
export function orderGateways(gateways, health) {
  return gateways.toSorted((a, b) => RANK[stateOf(health[a.key])] - RANK[stateOf(health[b.key])]);
}

/** What the response to an OPTIONS probe says about a gateway. */
export const probeOutcome = (status) => status === 503 ? "fail" : "ok";

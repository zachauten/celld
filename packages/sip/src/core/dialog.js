// The parts of a SIP dialog that need no celld:*: route sets and targets.
import { uriCandidate } from "./call.js";
import { parseNameAddr, splitList } from "./headers.js";

/**
 * The route set from the Record-Route values, in the order to send as Route.
 * Where we are the caller (UAC) it is `reversed`; where we are the callee it is
 * kept (RFC 3261 §12.1).
 */
export function routeSet(values, { reversed = false } = {}) {
  const routes = values.flatMap(splitList);
  return reversed ? routes.reverse() : routes;
}

/** Where the first route sends a request, or null without a route. Loose routing only. */
export function nextHop(routes) {
  const uri = parseNameAddr(routes[0])?.uri;
  return uri ? uriCandidate(uri) : null;
}

/** The URI of the first Contact in a header value, or null. */
export const contactTarget = (value) => parseNameAddr(splitList(value)[0])?.uri ?? null;

/** Our own Contact value. */
export const contactValue = (contactHost, transport) =>
  `<sip:celld@${contactHost}${transport === "tcp" ? ";transport=tcp" : ""}>`;

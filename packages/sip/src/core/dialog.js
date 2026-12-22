// The parts of a SIP dialog that need no celld:*: route sets, targets, and which
// addresses a request may name.
import { uriCandidate } from "./call.js";
import { hostPort } from "./gateways.js";
import { parseNameAddr, parseUri, splitList } from "./headers.js";
import { canonicalHost, isPrivate, splitHostPort, trunksAt } from "./net.js";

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

/**
 * Where requests to a Contact URI go, as `{ destination, transport }`, or null.
 * A URI that names no transport keeps `transport`.
 */
export function targetHop(uri, transport) {
  const parsed = parseUri(uri);
  if (parsed?.scheme !== "sip") return null;
  const named = parsed.params.transport?.toLowerCase();
  return {
    destination: hostPort({ host: parsed.host, port: parsed.port ?? 5060 }),
    transport: named ? (named === "tcp" ? "tcp" : "udp") : transport,
  };
}

/**
 * Whether a leg of the trunk `trunk`, null for none, may send a request with this
 * destination, Request-URI (`remoteTarget`) and route set: none of them may name
 * an address of a trunk that the leg is not of. A carrier trusts our address, so
 * anyone else who could steer a request to one could call at our cost.
 *
 * One exception, for a leg of no trunk: a Request-URI at a private address other
 * than the destination is a phone's own, behind a NAT, so a trunk's `sources`
 * do not count for it. Its gateways do.
 */
export function mayReach({ destination, remoteTarget, routes = [] }, trunks, trunk = null) {
  if (!trunks?.length) return true;
  const uris = [remoteTarget, ...routes.map((route) => parseNameAddr(route)?.uri)].map(parseUri);
  const sentTo = destination ? [splitHostPort(destination)] : [];
  // What cannot be read cannot be checked.
  if ([...uris, ...sentTo].includes(null)) return false;
  const namedBy = ({ host, port, params }) => [
    { host, port },
    ...(params.maddr ? [{ host: params.maddr, port }] : []),
  ];
  const allowed = (address, among) => {
    const at = trunksAt(address, among);
    return !at.length || at.includes(trunk);
  };
  const [target, ...routed] = uris;
  const gatewaysOnly = trunks.map(({ name, gateways }) => ({ name, gateways }));
  const behindNat = ({ host }) =>
    !trunk && sentTo.length > 0 && isPrivate(host) &&
    canonicalHost(host) !== canonicalHost(sentTo[0].host);
  return [...sentTo, ...routed.flatMap(namedBy)].every((address) => allowed(address, trunks)) &&
    namedBy(target).every((address) =>
      allowed(address, behindNat(address) ? gatewaysOnly : trunks)
    );
}

/**
 * The dialog of a leg of no trunk, without what it may not send to, so that an
 * answer that is refused can still be hung up: the Request-URI becomes `uri`,
 * the one that was called, and such routes are left out.
 */
export function withinReach(dialog, uri, trunks) {
  const { destination, remoteTarget, routes } = dialog;
  return {
    ...dialog,
    remoteTarget: mayReach({ destination, remoteTarget }, trunks) ? remoteTarget : uri,
    routes: routes.filter((route) =>
      mayReach({ destination, remoteTarget: uri, routes: [route] }, trunks)
    ),
  };
}

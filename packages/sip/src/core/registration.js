// The timing of an outbound registration.
import { parseNameAddr, splitList } from "./headers.js";

const seconds = (text) => /^\s*\d+\s*$/.test(text ?? "") ? Number(text) : undefined;

const portOf = ({ scheme, port }) => port ?? (scheme === "sips" ? 5061 : 5060);

const sameAddress = (a, b) =>
  a.user === b.user && a.host.toLowerCase() === b.host.toLowerCase() && portOf(a) === portOf(b);

/**
 * The lifetime in seconds that a 200 to REGISTER grants. `contacts` holds its
 * Contact values, which can list other devices too, `expires` its Expires
 * header, `contact` our URI and `requested` what we asked for, which the result
 * never exceeds.
 */
export function grantedExpiry({ contacts, expires, contact, requested }) {
  const ours = parseNameAddr(contact);
  const listed = contacts.flatMap(splitList).map(parseNameAddr).filter(Boolean);
  // A registrar may rewrite our Contact, for NAT, so a sole one is ours too.
  const match = listed.find((other) => sameAddress(other, ours)) ??
    (listed.length === 1 ? listed[0] : undefined);
  const granted = seconds(match?.params.expires) ?? seconds(expires) ??
    (match ? undefined : shortestExpiry(listed)) ?? requested;
  // Refreshing early is harmless. A huge value would put the refresh off forever.
  return Math.min(granted, requested);
}

// When none of the listed contacts is known to be ours, any of them may be. One
// that is gone, with 0, says nothing about ours.
function shortestExpiry(listed) {
  const values = listed.map(({ params }) => seconds(params.expires)).filter((n) => n > 0);
  return values.length ? Math.min(...values) : undefined;
}

// The longest lifetime that a 423 can make us ask for.
const MAX_MIN_EXPIRES = 86_400;

/**
 * The expiry to ask for after a 423 whose Min-Expires header is `header`, or
 * undefined if that is no help: unreadable, not above what was `requested`, or
 * more than a day.
 */
export function raisedExpiry(header, requested) {
  const minimum = seconds(header);
  return minimum > requested && minimum <= MAX_MIN_EXPIRES ? minimum : undefined;
}

/** Our Contact URI in a REGISTER, which the carrier sends its calls to. */
export function registerContact({ user, contactHost, transport }) {
  const parameter = transport === "udp" ? "" : `;transport=${transport}`;
  return `sip:${user}@${contactHost}${parameter}`;
}

/** Milliseconds until the refresh: half the lifetime, but not in a tight loop. */
export const refreshDelay = (granted) => Math.max(1000, granted * 500);

/** Milliseconds until the retry after this many consecutive failures. */
export const retryDelay = (failures, base, cap) => Math.min(base * 2 ** (failures - 1), cap);

// The timing of an outbound registration.
import { parseNameAddr, splitList } from "./headers.js";

const seconds = (text) => /^\s*\d+\s*$/.test(text ?? "") ? Number(text) : undefined;

const portOf = ({ scheme, port }) => port ?? (scheme === "sips" ? 5061 : 5060);

const sameAddress = (a, b) =>
  a.user === b.user && a.host.toLowerCase() === b.host.toLowerCase() && portOf(a) === portOf(b);

/**
 * The lifetime in seconds that a 200 to REGISTER grants. `contacts` holds its
 * Contact values, which can list other devices too, `expires` its Expires
 * header, `contact` our URI and `requested` what we asked for.
 */
export function grantedExpiry({ contacts, expires, contact, requested }) {
  const ours = parseNameAddr(contact);
  const listed = contacts.flatMap(splitList).map(parseNameAddr).filter(Boolean);
  // A registrar may rewrite our Contact, for NAT, so a sole one is ours too.
  const match = listed.find((other) => sameAddress(other, ours)) ??
    (listed.length === 1 ? listed[0] : undefined);
  return seconds(match?.params.expires) ?? seconds(expires) ?? requested;
}

/** Milliseconds until the refresh: half the lifetime, but not in a tight loop. */
export const refreshDelay = (granted) => Math.max(1000, granted * 500);

/** Milliseconds until the retry after this many consecutive failures. */
export const retryDelay = (failures, base, cap) => Math.min(base * 2 ** (failures - 1), cap);

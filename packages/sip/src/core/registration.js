// The timing of an outbound registration.
import { parseNameAddr, splitList } from "./headers.js";

const seconds = (text) => /^\s*\d+\s*$/.test(text ?? "") ? Number(text) : undefined;

const sameAddress = (a, b) =>
  a.user === b.user && a.host.toLowerCase() === b.host.toLowerCase() && a.port === b.port;

/**
 * The lifetime in seconds that a 200 to REGISTER grants. `contacts` holds its
 * Contact values, which can list other devices too, `expires` its Expires
 * header, `contact` our URI and `requested` what we asked for.
 */
export function grantedExpiry({ contacts, expires, contact, requested }) {
  const ours = parseNameAddr(contact);
  for (const value of contacts.flatMap(splitList)) {
    const listed = parseNameAddr(value);
    if (!listed || !sameAddress(listed, ours)) continue;
    const granted = seconds(listed.params.expires);
    if (granted !== undefined) return granted;
  }
  return seconds(expires) ?? requested;
}

/** Milliseconds until the refresh: half the lifetime, but not in a tight loop. */
export const refreshDelay = (granted) => Math.max(1000, granted * 500);

/** Milliseconds until the retry after this many consecutive failures. */
export const retryDelay = (failures, base, cap) => Math.min(base * 2 ** (failures - 1), cap);

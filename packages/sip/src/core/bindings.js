// The contacts registered for one address of record (RFC 3261 §10.3). A binding
// is { uri, q, expiresAt, updatedAt, callId, cseq, destination, transport },
// and a list of them is in the order of their latest registration.
import { parseNameAddr, splitList } from "./headers.js";

const DEFAULT_EXPIRES = 3600;
const MAX_CONTACTS = 10;
const MAX_URI_LENGTH = 512;

const failure = (status, reason, headers) => ({ status, reason, ...(headers && { headers }) });
const badRequest = () => failure(400, "Bad Request");

// A delta-seconds value, or undefined if there is none that can be read.
const seconds = (text) => /^\s*\d+\s*$/.test(text ?? "") ? Number(text) : undefined;

const live = (bindings, now) => bindings.filter((binding) => binding.expiresAt > now);

/**
 * Apply one REGISTER to the stored bindings. `contacts` holds the Contact
 * header values, `expires` the Expires header and `cseq` the CSeq header.
 * `destination` and `transport` are where the packet came from.
 *
 * Returns `{ bindings, changed }`, or `{ status, reason, headers }` to answer
 * with, in which case nothing changes.
 */
export function applyRegister(bindings, {
  contacts,
  expires,
  callId,
  cseq,
  destination,
  transport,
  now,
  minExpires = 60,
  maxExpires = 3600,
}) {
  const current = live(bindings, now);
  const unchanged = { bindings: current, changed: current.length !== bindings.length };
  const values = contacts.flatMap(splitList);
  if (values.length === 0) return unchanged;

  const sequence = seconds(/^\s*(\d+)/.exec(cseq ?? "")?.[1]);
  if (!callId || sequence === undefined) return badRequest();
  const stale = (binding) => binding.callId === callId && sequence <= binding.cseq;

  if (values.includes("*")) {
    if (values.length !== 1 || seconds(expires) !== 0) return badRequest();
    if (current.some(stale)) return failure(500, "Server Internal Error");
    return { bindings: [], changed: bindings.length > 0 };
  }

  const minimum = Number.isFinite(minExpires) ? minExpires : 60;
  const maximum = Math.max(Number.isFinite(maxExpires) ? maxExpires : 3600, minimum);
  const updated = new Map(current.map((binding) => [binding.uri, binding]));
  for (const value of values) {
    const contact = parseNameAddr(value);
    if (!contact || contact.uri.length > MAX_URI_LENGTH) return badRequest();
    const asked = seconds(contact.params.expires ?? expires);
    if (asked !== undefined && asked > 0 && asked < minimum) {
      return failure(423, "Interval Too Brief", { "Min-Expires": String(minimum) });
    }
    if (current.some((binding) => binding.uri === contact.uri && stale(binding))) {
      return failure(500, "Server Internal Error");
    }
    // Delete first, so that the new entry goes to the end.
    updated.delete(contact.uri);
    if (asked === 0) continue;
    const lifetime = Math.min(Math.max(asked ?? DEFAULT_EXPIRES, minimum), maximum);
    const q = /^(0(\.\d{0,3})?|1(\.0{0,3})?)$/.test(contact.params.q ?? "")
      ? Number(contact.params.q)
      : 1;
    updated.set(contact.uri, {
      uri: contact.uri,
      q,
      expiresAt: now + lifetime * 1000,
      updatedAt: now,
      callId,
      cseq: sequence,
      destination,
      transport,
    });
  }
  return { bindings: [...updated.values()].slice(-MAX_CONTACTS), changed: true };
}

/** The bindings that have not expired, best first: q, then the latest. */
export function activeBindings(bindings, now) {
  return live(bindings, now)
    .reverse()
    .sort((a, b) => b.q - a.q || b.updatedAt - a.updatedAt);
}

/** The Contact values of a 200 to REGISTER. */
export function contactValues(bindings, now) {
  return activeBindings(bindings, now).map(({ uri, q, expiresAt }) => {
    const weight = q === 1 ? "" : `;q=${q}`;
    return `<${uri}>${weight};expires=${Math.ceil((expiresAt - now) / 1000)}`;
  });
}

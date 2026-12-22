// SIP header values, parsed without celld:sip so that plain Node can test this.
import { MAX_KEY_BYTES, utf8Length } from "./callid.js";
import { normalizeIp, splitHostPort } from "./net.js";

// Split at `delimiter`, except inside a quoted string or angle brackets.
function splitUnquoted(value, delimiter) {
  const parts = [];
  let start = 0;
  let quoted = false;
  let angled = false;
  for (let i = 0; i < value.length; i++) {
    const c = value[i];
    if (quoted) {
      if (c === "\\") i++;
      else if (c === '"') quoted = false;
    } else if (angled) {
      if (c === ">") angled = false;
    } else if (c === '"') {
      quoted = true;
    } else if (c === "<") {
      angled = true;
    } else if (c === delimiter) {
      parts.push(value.slice(start, i));
      start = i + 1;
    }
  }
  parts.push(value.slice(start));
  return parts.map((part) => part.trim());
}

const unquote = (text) =>
  text.length >= 2 && text.startsWith('"') && text.endsWith('"')
    ? text.slice(1, -1).replace(/\\(.)/g, "$1")
    : text;

const parsePairs = (parts) =>
  Object.fromEntries(
    parts.filter(Boolean).map((part) => {
      const equals = part.indexOf("=");
      if (equals < 0) return [part.toLowerCase(), ""];
      const name = part.slice(0, equals).trim().toLowerCase();
      return [name, unquote(part.slice(equals + 1).trim())];
    }),
  );

/** The values of a comma-joined header such as Contact or Record-Route (not for auth headers). */
export const splitList = (value) => splitUnquoted(value ?? "", ",").filter(Boolean);

/** The header parameters of a Name-Addr or addr-spec value, with lowercase names. */
export const headerParams = (value) => parsePairs(splitUnquoted(value ?? "", ";").slice(1));

/** The `tag` parameter of a From or To value, or null. */
export const tagOf = (value) => headerParams(value).tag ?? null;

/** A sip: or sips: URI as `{ scheme, user, host, port, params }`, or null. */
export function parseUri(text) {
  const match = /^(sips?):([^\s<>"]+)$/i.exec(text ?? "");
  if (!match) return null;
  const [, scheme, rest] = match;
  // An "@" in the user part must be escaped, so the first one ends it.
  const at = rest.indexOf("@");
  if (at === 0) return null;
  const [hostPort, ...params] = rest.slice(at + 1).split("?")[0].split(";");
  const address = splitHostPort(hostPort);
  if (!address) return null;
  return {
    scheme: scheme.toLowerCase(),
    // Drop a password, which the userinfo can carry after a colon.
    user: at < 0 ? null : rest.slice(0, at).split(":")[0] || null,
    host: address.host,
    port: address.port,
    params: parsePairs(params),
  };
}

/**
 * One From, To, Contact or Route value as
 * `{ displayName, uri, scheme, user, host, port, uriParams, params }`, or null.
 */
export function parseNameAddr(value) {
  const address = splitUnquoted(value ?? "", ";")[0];
  const bracketed = /^((?:"(?:[^"\\]|\\.)*"|[^"<])*)<([^<>]*)>$/.exec(address);
  const uri = bracketed ? bracketed[2].trim() : address;
  const parsed = parseUri(uri);
  if (!parsed) return null;
  const { scheme, user, host, port, params: uriParams } = parsed;
  return {
    displayName: unquote(bracketed?.[1].trim() ?? "") || null,
    uri,
    scheme,
    user,
    host,
    port,
    uriParams,
    params: headerParams(value),
  };
}

/** The address of record, and Registrar key, of a user in our domain. */
export const aorFor = (user, domain) => `${user}@${domain}`;

/**
 * The address of record that a To value names: `{ aor }`, or `{ status, reason }`
 * to answer with. Softphones often put an address in place of the domain, so an
 * IP literal or the contact host counts as ours.
 */
export function aorOf(to, { domain, contactHost }) {
  const address = parseNameAddr(to);
  if (!address?.user) return { status: 400, reason: "Bad Request" };
  const host = address.host.toLowerCase().replace(/\.$/, "");
  const ours = normalizeIp(host) !== null ||
    host === domain.toLowerCase() ||
    host === splitHostPort(contactHost)?.host.toLowerCase();
  if (!ours) return { status: 403, reason: "Forbidden" };
  const aor = aorFor(address.user, domain);
  if (utf8Length(aor) > MAX_KEY_BYTES) return { status: 400, reason: "Bad Request" };
  return { aor };
}

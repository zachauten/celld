// Socket addresses, and matching a packet's source against configured ones.

const OCTET = "(?:25[0-5]|2[0-4]\\d|1\\d\\d|[1-9]?\\d)";
const IPV4 = new RegExp(`^${OCTET}(?:\\.${OCTET}){3}$`);

/** The canonical form of an IP address, with IPv4-mapped IPv6 as IPv4, or null. */
export function normalizeIp(text) {
  if (IPV4.test(text)) return text;
  if (typeof text !== "string" || !text.includes(":")) return null;
  const bare = text.split("%", 1)[0]; // without the zone of a link-local address
  if (!/^[0-9a-f:.]+$/i.test(bare)) return null;
  let ip;
  try {
    ip = new URL(`http://[${bare}]`).hostname.slice(1, -1);
  } catch {
    return null;
  }
  const mapped = /^::ffff:([0-9a-f]{1,4}):([0-9a-f]{1,4})$/.exec(ip);
  if (!mapped) return ip;
  const value = parseInt(mapped[1], 16) * 0x10000 + parseInt(mapped[2], 16);
  return [24, 16, 8, 0].map((shift) => (value >>> shift) & 255).join(".");
}

/**
 * Split `host`, `host:port` or `[v6]:port` into `{ host, port }`, without
 * brackets and with a null port if there is none, or return null.
 */
export function splitHostPort(text) {
  if (typeof text !== "string") return null;
  // The last form is an unbracketed mapped address, which can carry a port.
  // Any other unbracketed IPv6 address cannot.
  // No two parts of these patterns can match the same character, so that a
  // hostile text is refused in linear time.
  const match = /^\[([^\]:]*:[^\]]*)\](?::(\d+))?$/.exec(text) ??
    /^([A-Za-z0-9._-]+)(?::(\d+))?$/.exec(text) ??
    /^(::ffff:\d+(?:\.\d+){3})(?::(\d+))?$/i.exec(text);
  if (!match) {
    return normalizeIp(text) === null ? null : { host: text, port: null };
  }
  const [, host, digits] = match;
  if (host.includes(":") && normalizeIp(host) === null) return null;
  const port = digits === undefined ? null : Number(digits);
  if (port !== null && (port < 1 || port > 65535)) return null;
  return { host, port };
}

/** An address such as `request.remoteAddress` as `{ ip, port }`, or null. */
export function parseAddress(text) {
  const parts = splitHostPort(text);
  const ip = parts && normalizeIp(parts.host);
  return ip ? { ip, port: parts.port } : null;
}

const toInt = (ipv4) => ipv4.split(".").reduce((n, octet) => n * 256 + Number(octet), 0);

function matches(source, entry) {
  if (!entry.includes("/")) {
    const want = parseAddress(entry);
    return want !== null && want.ip === source.ip &&
      (want.port === null || want.port === source.port);
  }
  const cidr = /^([\d.]+)\/(\d{1,2})$/.exec(entry);
  if (!cidr || !IPV4.test(cidr[1]) || !IPV4.test(source.ip)) return false;
  const bits = Number(cidr[2]);
  if (bits > 32) return false;
  // A shift by 32 does nothing in JavaScript.
  const mask = bits === 0 ? 0 : 0xffffffff << (32 - bits);
  return ((toInt(source.ip) ^ toInt(cidr[1])) & mask) === 0;
}

/** Whether a source address matches any entry: `ip`, `ip:port` or IPv4 CIDR. */
export function matchSource(source, entries = []) {
  const from = parseAddress(source);
  return from !== null && entries.some((entry) => matches(from, entry));
}

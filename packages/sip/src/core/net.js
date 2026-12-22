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

const PRIVATE_V4 = [
  "10.0.0.0/8",
  "172.16.0.0/12",
  "192.168.0.0/16",
  "100.64.0.0/10",
  "169.254.0.0/16",
];

/** Whether `host` is an address that is only good inside its own network. */
export function isPrivate(host) {
  const ip = canonicalHost(host);
  if (IPV4.test(ip)) return matchSource(ip, PRIVATE_V4);
  return /^(f[cd][0-9a-f]{2}|fe[89ab][0-9a-f]):/.test(ip);
}

/** A host name or address written one way, to compare. */
export function canonicalHost(host) {
  const text = String(host).replace(/^\[(.*)\]$/, "$1").toLowerCase().replace(/\.$/, "");
  const ip = normalizeIp(text);
  if (ip) return ip;
  // A resolver takes 3405803781 and 127.1 for addresses, and so does this.
  try {
    return new URL(`http://${text}`).hostname.replace(/\.$/, "");
  } catch {
    return text;
  }
}

const isLoopback = (host) =>
  (IPV4.test(host) && host.startsWith("127.")) || host === "::1" ||
  host === "localhost" || host.endsWith(".localhost");

const CIDR = /^([\d.]+)\/(\d{1,2})$/;

/** The address and prefix length of an IPv4 CIDR, or null. */
function parseCidr(entry) {
  const [, base, bits] = CIDR.exec(entry) ?? [];
  return base && IPV4.test(base) && Number(bits) <= 32 ? { base, bits: Number(bits) } : null;
}

function matches(source, entry, anyPort) {
  if (!entry.includes("/")) {
    const want = parseAddress(entry);
    return want !== null && want.ip === source.ip &&
      (anyPort || want.port === null || want.port === source.port);
  }
  const cidr = parseCidr(entry);
  if (!cidr || !IPV4.test(source.ip)) return false;
  // A shift by 32 does nothing in JavaScript.
  const mask = cidr.bits === 0 ? 0 : 0xffffffff << (32 - cidr.bits);
  return ((toInt(source.ip) ^ toInt(cidr.base)) & mask) === 0;
}

/**
 * Whether a source address matches any entry: `ip`, `ip:port` or IPv4 CIDR.
 * With `anyPort` the port of an entry does not count, which is for TCP, where
 * the port of the peer is ephemeral.
 */
export function matchSource(source, entries = [], { anyPort = false } = {}) {
  const from = parseAddress(source);
  return from !== null && entries.some((entry) => matches(from, entry, anyPort));
}

/**
 * The names of the trunks that `host` and `port` are an address of, as a gateway
 * or a source. The port counts only on loopback, where several services share
 * one address. A host name is compared as written, not resolved.
 */
export function trunksAt({ host, port }, trunks = []) {
  const want = canonicalHost(host);
  const local = isLoopback(want);
  const at = port ?? 5060;
  const source = `${want.includes(":") ? `[${want}]` : want}:${at}`;
  const isGateway = (gateway) =>
    canonicalHost(gateway.host) === want && (!local || (gateway.port ?? 5060) === at);
  return trunks
    .filter(({ gateways = [], sources = [] }) =>
      gateways.some(isGateway) || matchSource(source, sources, { anyPort: !local })
    )
    .map(({ name }) => name);
}

/** `config`, or an error for a trunk source that could never match. */
export function checkTrunks(config) {
  for (const { name, sources = [] } of config.trunks ?? []) {
    if (!Array.isArray(sources)) {
      throw new Error(`sip: trunk "${name}": sources must be a list`);
    }
    for (const entry of sources) {
      const usable = typeof entry === "string" &&
        (entry.includes("/") ? parseCidr(entry) : parseAddress(entry)) !== null;
      if (!usable) {
        throw new Error(
          `sip: trunk "${name}": unsupported source ${JSON.stringify(entry)}: ` +
            "use an IP address, ip:port or IPv4 CIDR",
        );
      }
    }
  }
  return config;
}

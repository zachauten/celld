// The passwords and the nonce secret come from .dev.vars (see README.md).
export function config(env) {
  return {
    domain: env.SIP_DOMAIN,
    // The address that peers use to reach this node. The listen address can
    // be 0.0.0.0, so the library cannot derive it.
    contactHost: env.SIP_CONTACT_HOST,
    nonceSecret: env.SIP_NONCE_SECRET,
    // The shortest registration accepted, in seconds. Vars are strings.
    minExpires: Number(env.SIP_MIN_EXPIRES || 60),
    users: { alice: env.ALICE_PASSWORD, bob: env.BOB_PASSWORD },
    trunks: [
      {
        name: "carrier-a",
        sources: ["203.0.113.0/24"],
        gateways: [{ host: "gw1.example.net", port: 5060, transport: "udp" }],
        auth: { username: "acct", password: env.CARRIER_A_PASSWORD },
        maxChannels: 30,
        maxCps: 5,
      },
    ],
  };
}

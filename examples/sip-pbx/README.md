# SIP PBX

A small PBX built on the SIP Durable Object library in
[`packages/sip`](../../packages/sip). The library is described in
[the SIP docs](../../docs/services/sip.md#durable-object-library), with its
limitations.

- Phones register as `alice` or `bob` and call each other. Each call is
  challenged for the caller's password.
- Dial `echo` to hear yourself.
- A user who dials a phone number (three digits or more, `+` optional) calls it
  through the trunk `carrier-a`.
- A call from the trunk's `sources` rings the user that it names, without a
  password. Anyone else is refused.
- Media is anchored: RTP goes through this node.

## Set up

You need `esbuild` on `PATH` and a `celld` binary. To build one from this
repository, run `cargo build --profile lab --locked -p celld` and use
`target/lab/celld` below.

Create `examples/sip-pbx/.dev.vars`. Git ignores it.

```sh
SIP_NONCE_SECRET=<a long random string>
ALICE_PASSWORD=<a password for alice>
BOB_PASSWORD=<a password for bob>
CARRIER_A_PASSWORD=<the carrier's password; anything for this demo>
```

`celld dev` reads the file, and an entry in it overrides the same name in the
`vars` of `wrangler.jsonc`. Without the nonce secret, registration fails with
500.

## Run

For softphones on the same machine, from the repository root:

```sh
CELLD_SIP_ADDR=127.0.0.1:5060 CELLD_MEDIA_LISTEN_ADDR=127.0.0.1 \
  celld dev --logs examples/sip-pbx
```

| Variable | Meaning |
| --- | --- |
| `CELLD_SIP_ADDR` | SIP listener, UDP and TCP. Set it even though `127.0.0.1:5060` is the default: without it, a port in use only logs a warning, and celld starts without SIP. |
| `CELLD_MEDIA_LISTEN_ADDR` | Address that RTP sockets bind. Default `0.0.0.0`. |
| `CELLD_MEDIA_ADVERTISE_ADDR` | Address that SDP tells peers to send RTP to. |

For phones on other machines, add the address of this machine to `.dev.vars`,
here `192.0.2.10`:

```sh
SIP_CONTACT_HOST=192.0.2.10
```

and run:

```sh
CELLD_SIP_ADDR=0.0.0.0:5060 CELLD_MEDIA_ADVERTISE_ADDR=192.0.2.10 \
  celld dev --logs examples/sip-pbx
```

`SIP_CONTACT_HOST` goes into the `Contact` header, where phones send their `ACK`
and `BYE`. If SIP is not on port 5060, include the port, as in
`127.0.0.1:5070`. Without `CELLD_MEDIA_ADVERTISE_ADDR`, the offer to a callee
on another machine can name `127.0.0.1`.

## Softphones

| Setting | Value |
| --- | --- |
| User name | `alice` or `bob` |
| Password | from `.dev.vars` |
| Domain or server | The machine's address, such as `127.0.0.1`. Or use `pbx.test` with the outbound proxy `127.0.0.1:5060`. |
| Transport | UDP or TCP. There is no TLS. |
| Codecs | PCMU or PCMA |
| SRTP | Off or optional. A callee is offered plain RTP. |

A softphone on the same machine as celld needs a local SIP port other than 5060.

## Calls

1. Register both phones.
2. From alice, call `bob` (`sip:bob@127.0.0.1`).
3. Call `echo` and speak.

A phone number goes to `carrier-a`, which is a placeholder
(`gw1.example.net`, `203.0.113.0/24`): such a call fails until you put your
carrier in `config.js`.

## Notes

`celld dev` watches only the project directory. Restart it after a change in
`packages/sip`.

A Cron Trigger starts each trunk in `config.js` once a minute. The trunk then
sends OPTIONS to its gateways every 30 seconds, and registers if it has a
`register` setting.

Only a call to a trunk reaches the carrier. celld refuses a phone that
registers a contact at a carrier's address, or that names one in a call. List
every address of the carrier in the trunk's `sources`, also when you give its
gateway by name.

A call to a trunk moves to the next gateway after a 503 or a send error. A
gateway that does not answer, whose name does not resolve or whose TCP port is
closed costs that call a 408 after 25 seconds, and later calls try it last.

`SIP_MIN_EXPIRES` sets the shortest registration accepted, 60 seconds by
default.

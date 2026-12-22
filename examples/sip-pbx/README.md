# SIP PBX

An example of the SIP Durable Object library in `packages/sip`. Phones can
register as `alice` or `bob`. Calls are not done yet: the Call object gives a
stub 200 response.

A Cron Trigger starts each trunk in `config.js` once a minute. The trunk then
sends OPTIONS to its gateways every 30 seconds, and registers if it has a
`register` setting.

```sh
celld dev --logs examples/sip-pbx
```

The SIP listener is `127.0.0.1:5060` unless `CELLD_SIP_ADDR` says otherwise.

Set `SIP_NONCE_SECRET`, `ALICE_PASSWORD`, `BOB_PASSWORD` and
`CARRIER_A_PASSWORD` in `examples/sip-pbx/.dev.vars`, which Git ignores.
Registration fails with 500 without the nonce secret. `SIP_MIN_EXPIRES` sets the
shortest registration accepted, 60 seconds by default.

`celld dev` watches only the project directory. Restart it after a change in
`packages/sip`.

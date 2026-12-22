# SIP PBX

An example of the SIP Durable Object library in `packages/sip`. Phones can
register as `alice` or `bob` and call each other. A user is challenged for each
call, a caller that matches a trunk's `sources` is let through, and anyone else
is refused. Media is anchored: RTP goes through this node. The number `echo`
answers and plays back what it hears.

`CELLD_MEDIA_LISTEN_ADDR` is the address that RTP sockets bind, and
`CELLD_MEDIA_ADVERTISE_ADDR` the one that peers are told to send to.

A call to a trunk moves to the next gateway after a 503 only. A gateway that
does not answer, or whose TCP port is closed, costs that call a 408, and later
calls try it last.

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

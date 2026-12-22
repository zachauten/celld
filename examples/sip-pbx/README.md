# SIP PBX

An example of the SIP Durable Object library in `packages/sip`. The library is
a skeleton at present: the Call and Registrar objects give a stub 200 response.

```sh
celld dev --logs examples/sip-pbx
```

The SIP listener is `127.0.0.1:5060` unless `CELLD_SIP_ADDR` says otherwise.

Set `SIP_NONCE_SECRET`, `ALICE_PASSWORD`, `BOB_PASSWORD` and
`CARRIER_A_PASSWORD` in `examples/sip-pbx/.dev.vars`, which Git ignores.

`celld dev` watches only the project directory. Restart it after a change in
`packages/sip`.

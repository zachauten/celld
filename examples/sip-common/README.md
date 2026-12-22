# Logins for the SIP examples

Every `sip-*` example that takes calls uses [`auth.js`](auth.js), which decides who may call before a Durable Object is touched. Without its variables an example answers every call with `503` and logs which one is missing.

## Local development

```sh
cp examples/sip-common/.dev.vars.example examples/sip-media-echo/.dev.vars
```

That gives a phone two accounts in the realm `celld.local`: `alice` with the password `alice-dev-only`, and `bob` with `bob-dev-only`. The values are public, so never deploy them.

SIPp's built-in scenarios cannot log in. For those, set `SIP_OPEN_FOR_TESTING=true` in `.dev.vars` and keep celld on `127.0.0.1`. Anyone who reaches it can then place calls through it.

## Variables

| Variable | Meaning |
| --- | --- |
| `SIP_NONCE_SECRET` | Signs login nonces and call tags. At least 16 characters, for example from `openssl rand -hex 32` |
| `SIP_REALM` | The name that a phone shows for this service. It is part of each password hash |
| `SIP_USERS` | JSON: `{"alice": {"ha1": {"SHA-256": "...", "MD5": "..."}, "dial": ["echo", "+1555*"]}}` |
| `SIP_TRUNK_DIAL` | What a trusted source may dial without a login, as in `+15551234567,+1555*`. Nothing by default |
| `SIP_OPEN_FOR_TESTING` | `true` turns logins and dial rules off, and lets a caller pick the forward target |

A password hash (HA1) covers `user:realm:password`:

```sh
printf 'alice:sip.example.com:her-password' | shasum -a 256
printf 'alice:sip.example.com:her-password' | md5sum   # for phones without SHA-256
```

An HA1 is as good as the password within its realm, so keep `SIP_USERS` as private as the passwords.

`dial` lists whole names or numbers, and prefixes that end in `*`. A user without `dial` reaches only names and extensions of up to four digits, so no outside number.

`celld deploy` does not read `.dev.vars`. Deploy with a copy of the Wrangler config that has these variables under `vars`, and keep that copy out of version control:

```sh
celld deploy --config examples/sip-media-echo/wrangler.production.jsonc --bucket "$CELLD_BUCKET"
```

## How a request is let in

1. A new call or a `REGISTER` has to log in, unless it comes from a source that the operator trusts (`request.peer.trusted`).
2. The Worker then checks what the user may dial, gives the call a tag signed with `SIP_NONCE_SECRET`, and sends it in a `100 Trying`.
3. The other side repeats the tag in `ACK`, `BYE` and re-`INVITE`, so those need no login. A `CANCEL` has no tag of its own, but the runtime adds the one it saw as `request.toTag`. The tag is bound to the Call-ID, not to the user: another user who logs in and learns the Call-ID can get a valid tag for it, and so end that call. Someone who can read unencrypted SIP on the way can copy it, as with any SIP call.
4. A request without a valid tag that cannot be asked to log in gets `481`, or is dropped if it takes no response.

The HTTP pages of the examples have no login. Keep that port private.

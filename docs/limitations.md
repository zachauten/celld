# Limitations

celld v0.6.3 is a beta release with these operational limits. See
[Cloudflare compatibility](cloudflare-compat.md) for the supported services,
APIs, and Wrangler configuration.

## Fleets

- A fleet runs one application. celld has no account service, multi-tenant
  scheduler, or managed ingress.
- A fleet stores its durable state in an S3-compatible bucket, a Google Cloud
  Storage bucket, or an Azure Blob Storage container. Only `celld dev` can use
  the local SQLite object store.
- Ownership balancing counts cells by node weight, not by CPU or memory use.
  It moves only hibernated cells, so a fleet without idle eviction balances
  only the cells that hibernate on their own.

## Networking and security

- celld terminates TLS for SIP only. Terminate public HTTPS at an ingress proxy, and
  put the internal listener on a private network or an encrypted overlay.
- Peer traffic is plaintext HTTP. The fleet HMAC authenticates tunnel
  establishment and control requests but does not encrypt data, so the network
  must provide confidentiality.
- The fleet bucket controls the fleet. Give its credentials access to one fleet
  only. See [Security](security.md).

## SIP and audio

- Audio is G.711 (PCMU and PCMA) only. celld refuses an offer without it with
  `488`: no Opus, G.722, G.729, T.38 fax, or WebRTC.
- There are no reliable provisional responses (`100rel`), session timers, or
  STIR/SHAKEN signatures.
- Phones and carriers must reach each node at an address of its own. A load
  balancer in front of SIP is not supported. See
  [More than one node](services/sip.md#more-than-one-node).
- A call lives on one node. A crash of that node ends its calls. A planned stop
  can wait for them, but not for a call whose audio takes another way. See
  [Stopping a node](services/sip.md#stopping-a-node).
- Under a flood of forged UDP packets, sources that logged in within the last
  hour, answered calls and trusted networks keep their share of the node. A
  phone that logs in for the first time competes with the flood.
- On Fly.io, public UDP needs a service entry for each port, which leaves about
  8 call legs for a node. Use a host with a wide public UDP range for real
  traffic.
- It has not run with a real carrier, nor for longer than a few minutes under
  full load. See [Before launch](services/sip.md#before-launch).

## Object storage credentials

- The credential methods differ by provider. See
  [Configure object storage](README.md#configure-object-storage).
- Azure identity works only in the public Azure cloud. A managed identity from
  Azure App Service or Azure Container Apps does not work. Use a workload
  identity or a storage account key there.

## WebSockets

- An outbound Durable Object WebSocket keeps its cell resident. It closes when
  the cell moves to another node, so the application must store the
  connection intent and reconnect.
- A node limits the resident cells and outbound WebSockets.

## Platforms

- The installer supplies binaries for Linux x86-64, Linux ARM64, and Apple
  Silicon. Windows is not supported.

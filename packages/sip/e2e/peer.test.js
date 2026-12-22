// The fake peer's inbound side, without celld: later tests use it as the B leg
// and as a carrier.
import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { Peer } from "./peer.js";

let caller;
let callee;

before(async () => {
  callee = await Peer.open();
  caller = await Peer.open({
    target: { host: callee.host, port: callee.port },
  });
});

after(async () => {
  await caller?.close();
  await callee?.close();
});

test("a peer answers an inbound INVITE and receives the ACK", async () => {
  const contact = `sip:callee@127.0.0.1:${callee.port}`;
  const sdp = "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\n";
  callee.onRequest((request) => {
    if (request.method !== "INVITE") return;
    callee.reply(request, 180, "Ringing", { toTag: "bleg-1" });
    callee.reply(request, 200, "OK", {
      toTag: "bleg-1",
      headers: [["Contact", `<${contact}>`], ["Content-Type", "application/sdp"]],
      body: sdp,
    });
  });

  const invite = caller.request("INVITE", "sip:callee@example.test");
  const ringing = await caller.waitResponse(invite, () => true);
  assert.equal(ringing.status, 180);
  const ok = await caller.waitResponse(invite);
  assert.equal(ok.status, 200);
  assert.match(ok.get("to"), /;tag=bleg-1$/);
  assert.match(ok.get("via"), new RegExp(`branch=${invite.branch};`));
  assert.equal(ok.get("cseq"), "1 INVITE");
  assert.equal(ok.body, sdp);

  caller.ack(invite, ok);
  const ack = await callee.waitFor((m) => m.method === "ACK");
  assert.equal(ack.uri, contact);
  assert.equal(ack.get("to"), ok.get("to"));
  assert.equal(ack.get("call-id"), invite.callId);
  assert.equal(ack.get("cseq"), "1 ACK");
});

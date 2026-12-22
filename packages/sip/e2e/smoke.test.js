import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { startCelld } from "./celld.js";
import { Peer, token } from "./peer.js";

const EXAMPLE = fileURLToPath(new URL("../../../examples/sip-pbx", import.meta.url));

describe("smoke", () => {
  let celld;
  let peer;

  before(async () => {
    celld = await startCelld(EXAMPLE);
    peer = await Peer.open({ target: celld.sip });
  });

  after(async () => {
    await peer?.close();
    await celld?.stop();
  });

  const uri = (user) => `sip:${user}@127.0.0.1:${celld.sipPort}`;

  test("OPTIONS outside a dialog is answered by the Worker", async () => {
    const options = peer.request("OPTIONS", uri("smoke"));
    const response = await peer.waitResponse(options);
    assert.equal(response.status, 200);
    assert.equal(response.get("x-sip-do"), null);
    assert.match(response.get("allow"), /\bINVITE\b/);
  });

  test("a request in a dialog gets one response, from the Call object", async () => {
    const info = peer.request("INFO", uri("smoke"), {
      toHeader: `<${uri("smoke")}>;tag=celld-1`,
    });
    const response = await peer.waitResponse(info);
    assert.equal(response.status, 200);
    assert.equal(response.get("x-sip-do"), "Call");
    assert.equal(response.get("x-sip-do-name"), info.callId);
    await sleep(1500);
    assert.equal(peer.responses(info).length, 1);
  });

  test("our B leg reaches the A leg's Call object", async () => {
    const callId = `${token()}@127.0.0.1`;
    const bye = peer.request("BYE", uri("smoke"), {
      callId: `b2b-1-${callId}`,
      toHeader: `<${uri("smoke")}>;tag=bleg-1`,
    });
    const response = await peer.waitResponse(bye);
    assert.equal(response.get("x-sip-do-name"), callId);
  });

  test("a Call-ID too long to name an object gets 400", async () => {
    const options = peer.request("OPTIONS", uri("smoke"), { callId: "a".repeat(256) });
    assert.equal((await peer.waitResponse(options)).status, 400);
  });

  const register = (to) =>
    peer.request("REGISTER", `sip:127.0.0.1:${celld.sipPort}`, { toHeader: `<${to}>` });

  test("REGISTER reaches the Registrar class exported as a const", async () => {
    // The address forms show that celld parses an IP literal as Node does.
    for (const host of ["pbx.test", "127.0.0.1:5060", "[2001:DB8::1]"]) {
      const response = await peer.waitResponse(register(`sip:alice@${host}`));
      assert.equal(response.status, 200, host);
      assert.equal(response.get("x-sip-do"), "Registrar");
      assert.equal(response.get("x-sip-do-name"), "alice@pbx.test");
    }
  });

  test("REGISTER for another domain gets 403", async () => {
    const response = await peer.waitResponse(register("sip:alice@other.test"));
    assert.equal(response.status, 403);
    assert.equal(response.get("x-sip-do"), null);
  });

  // The control for the CANCEL test: the same delayed INVITE, not cancelled.
  test("a delayed INVITE gets its answer", async () => {
    const invite = peer.request("INVITE", uri("delay"));
    const response = await peer.waitResponse(invite);
    assert.equal(response.status, 200);
    assert.equal(response.get("x-sip-do-name"), invite.callId);
    peer.ack(invite, response);
    assert.ok(!celld.output.includes(`call-id=${invite.callId}`));
    assert.ok(!celld.output.includes(`abandon call=${invite.callId}`));
  });

  test("a call whose 2xx is rejected after CANCEL is abandoned", async () => {
    const invite = peer.request("INVITE", uri("delay"));
    await peer.waitResponse(invite, (m) => m.status === 100);
    const cancel = peer.cancel(invite);
    assert.equal((await peer.waitResponse(cancel)).status, 200);
    const final = await peer.waitResponse(invite);
    assert.equal(final.status, 487);
    peer.ack(invite, final);

    await celld.waitForOutput(
      new RegExp(`respond failed: method=INVITE call-id=${invite.callId}: (.*)`),
    );
    await celld.waitForOutput(new RegExp(`abandon call=${invite.callId}`));
    // No answer follows the 487.
    assert.deepEqual(
      peer.responses(invite).map((m) => m.status).filter((s) => s >= 200),
      [487],
    );
  });
});

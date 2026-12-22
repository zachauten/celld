import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { startCelld } from "./celld.js";
import { Peer } from "./peer.js";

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

  test("OPTIONS returns 200 once, through the Call object", async () => {
    const options = peer.request("OPTIONS", uri("smoke"));
    const response = await peer.waitResponse(options);
    assert.equal(response.status, 200);
    assert.equal(response.get("x-sip-do"), "Call");
    assert.equal(response.get("x-sip-do-name"), options.callId);
    await sleep(1500);
    assert.equal(peer.responses(options).length, 1);
  });

  test("REGISTER reaches the Registrar class exported as a const", async () => {
    const register = peer.request("REGISTER", `sip:127.0.0.1:${celld.sipPort}`, {
      toHeader: "<sip:alice@pbx.test>",
    });
    const response = await peer.waitResponse(register);
    assert.equal(response.status, 200);
    assert.equal(response.get("x-sip-do"), "Registrar");
    assert.equal(response.get("x-sip-do-name"), "alice@pbx.test");
  });

  // The control for the CANCEL test: the same delayed INVITE, not cancelled.
  test("a delayed INVITE gets its answer", async () => {
    const invite = peer.request("INVITE", uri("delay"));
    const response = await peer.waitResponse(invite);
    assert.equal(response.status, 200);
    peer.ack(invite, response);
    assert.ok(!celld.output.includes(`call-id=${invite.callId}`));
  });

  test("respond() rejects after the caller cancels", async () => {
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
    // No answer follows the 487.
    assert.deepEqual(
      peer.responses(invite).map((m) => m.status).filter((s) => s >= 200),
      [487],
    );
  });
});

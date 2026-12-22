import assert from "node:assert/strict";
import { after, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { startCelld } from "./celld.js";
import { Peer } from "./peer.js";

const PROJECT = fileURLToPath(new URL("./fixture", import.meta.url));

describe("smoke", () => {
  let celld;
  let peer;

  before(async () => {
    celld = await startCelld(PROJECT);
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

  // Only the Call object answers 481: the Worker does not know any call.
  test("a request in an unknown dialog gets one 481, from the Call object", async () => {
    const info = peer.request("INFO", uri("smoke"), {
      toHeader: `<${uri("smoke")}>;tag=celld-1`,
    });
    const response = await peer.waitResponse(info);
    assert.equal(response.status, 481);
    await sleep(1500);
    assert.equal(peer.responses(info).length, 1);
  });

  test("a Call-ID too long to name an object gets 400", async () => {
    const options = peer.request("OPTIONS", uri("smoke"), { callId: "a".repeat(256) });
    assert.equal((await peer.waitResponse(options)).status, 400);
  });

  const register = (to) =>
    peer.request("REGISTER", `sip:127.0.0.1:${celld.sipPort}`, { toHeader: `<${to}>` });

  test("REGISTER reaches the Registrar class", async () => {
    // The address forms show that celld parses an IP literal as Node does.
    for (const host of ["pbx.test", "127.0.0.1:5060", "[2001:DB8::1]"]) {
      const response = await peer.waitResponse(register(`sip:alice@${host}`));
      assert.equal(response.status, 401, host);
      assert.match(response.get("www-authenticate"), /^Digest realm="pbx\.test"/);
    }
  });

  test("REGISTER for another domain gets 403", async () => {
    const response = await peer.waitResponse(register("sip:alice@other.test"));
    assert.equal(response.status, 403);
    assert.equal(response.get("www-authenticate"), null);
  });
});

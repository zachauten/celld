// An ended call is kept for a while, then the Call object deletes its storage.
import assert from "node:assert/strict";
import { rm, writeFile } from "node:fs/promises";
import { after, before, describe, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { startCelld } from "./celld.js";
import { Peer, token } from "./peer.js";

const PROJECT = fileURLToPath(new URL("./fixture", import.meta.url));
const DEV_VARS = fileURLToPath(new URL("./fixture/.dev.vars", import.meta.url));
const RETENTION = 2_000;
const SDP = "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=-\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\n" +
  "m=audio 4000 RTP/AVP 0\r\n";
const SDP_TYPE = ["Content-Type", "application/sdp"];

describe("an ended call", () => {
  let celld;
  let caller;
  let callee;

  before(async () => {
    await writeFile(DEV_VARS, `E2E_CALL='${JSON.stringify({ endedRetentionMs: RETENTION })}'\n`);
    celld = await startCelld(PROJECT);
    [caller, callee] = await Promise.all([
      Peer.open({ target: celld.sip }),
      Peer.open({ target: celld.sip }),
    ]);
    callee.onRequest((request) => {
      if (request.method === "BYE") callee.reply(request, 200, "OK");
    });
  });

  after(async () => {
    await celld?.stop();
    await caller?.close();
    await callee?.close();
    await rm(DEV_VARS, { force: true });
  });

  /** The keys that the Call object of `callId` has stored. */
  async function stored(callId) {
    const response = await fetch(`http://127.0.0.1:${celld.httpPort}/`, {
      method: "POST",
      body: JSON.stringify({ call: callId, method: "storedKeys" }),
    });
    assert.equal(response.status, 200, await response.clone().text());
    return response.json();
  }

  async function deleted(callId) {
    const deadline = Date.now() + RETENTION + 8_000;
    while ((await stored(callId)).length) {
      assert.ok(Date.now() < deadline, "the record was not deleted");
      await sleep(100);
    }
  }

  /** An anonymous caller, whose INVITEs all have one Call-ID and From tag. */
  function phone() {
    const callId = `${token()}@127.0.0.1`;
    const from = `<sip:mallory@evil.test>;tag=${token()}`;
    const invite = async (action, cseq = 1) => {
      const sent = caller.request("INVITE", "sip:bob@pbx.test", {
        callId,
        from,
        cseq,
        headers: [["X-Test-Action", JSON.stringify(action)], SDP_TYPE],
        body: SDP,
      });
      return { sent, final: () => caller.waitResponse(sent) };
    };
    const refused = async (cseq) => {
      const call = await invite({ action: "reject", status: 486 }, cseq);
      const response = await call.final();
      caller.ack(call.sent, response);
      return response.status;
    };
    const answered = async (cseq) => {
      const action = {
        action: "forward",
        targets: [{ uri: `sip:bob@127.0.0.1:${callee.port}` }],
      };
      const call = await invite(action, cseq);
      const leg = await callee.waitFor((m) =>
        m.method === "INVITE" && m.get("call-id").endsWith(callId)
      );
      callee.reply(leg, 200, "OK", {
        headers: [["Contact", `<sip:bob@127.0.0.1:${callee.port}>`], SDP_TYPE],
        body: SDP,
      });
      const response = await call.final();
      assert.equal(response.status, 200);
      caller.ack(call.sent, response);
      const bye = async (cseq) => {
        const sentBye = caller.request("BYE", "sip:celld@127.0.0.1", {
          callId,
          from,
          cseq,
          toHeader: response.get("to"),
        });
        return (await caller.waitResponse(sentBye)).status;
      };
      return { bye };
    };
    return { callId, refused, answered };
  }

  test("answers a repeated BYE until its record is deleted", async () => {
    const { callId, answered } = phone();
    const call = await answered(1);
    assert.equal(await call.bye(2), 200);
    assert.equal(await call.bye(3), 200);
    assert.deepEqual(await stored(callId), ["call"]);
    await deleted(callId);
    assert.equal(await call.bye(4), 481);
    // Then the Call-ID is free, even with the CSeq that it had.
    assert.equal(await (await answered(1)).bye(2), 200);
  });

  test("is deleted when it was refused too", async () => {
    const { callId, refused } = phone();
    assert.equal(await refused(1), 486);
    assert.equal(await refused(1), 482);
    assert.deepEqual(await stored(callId), ["call"]);
    await deleted(callId);
    assert.equal(await refused(1), 486);
  });

  test("leaves alone the call that takes its place", async () => {
    const { callId, refused, answered } = phone();
    assert.equal(await refused(1), 486);
    const call = await answered(2);
    await sleep(RETENTION + 1_000);
    assert.deepEqual(await stored(callId), ["call"]);
    assert.equal(await call.bye(3), 200);
    await deleted(callId);
  });
});

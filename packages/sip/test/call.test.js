import assert from "node:assert/strict";
import { describe, test } from "node:test";
import {
  admitInvite,
  attemptFailure,
  bLegCallId,
  callerUri,
  cdrOf,
  cseqNumber,
  failureResponse,
  gatewayReport,
  identifyCaller,
  inviteProblem,
  isHeaderSafe,
  matchLeg,
  maxForwards,
  nextStep,
  numberUser,
  planAction,
  uriCandidate,
  userAor,
} from "../src/core/call.js";
import { callKey } from "../src/core/callid.js";

const config = {
  domain: "pbx.test",
  contactHost: "198.51.100.1:5062",
  trunks: [{ name: "carrier", sources: ["203.0.113.0/24"] }, { name: "outbound-only" }],
};

test("reads the CSeq number", () => {
  assert.equal(cseqNumber("42 INVITE"), 42);
  assert.equal(cseqNumber(null), 0);
});

test("our B-leg Call-ID leads back to the A leg", () => {
  assert.equal(callKey(bLegCallId(3, "a@b"), "bleg-1"), "a@b");
});

describe("an initial INVITE", () => {
  const headers = (values) => {
    const all = { "call-id": "a@b", from: "<sip:a@h>;tag=1", to: "<sip:b@h>", ...values };
    return {
      header: (name) => all[name] ?? null,
      headerValues: (name) => all[name] ? [all[name]] : [],
      bodyLength: 10,
    };
  };

  test("is taken as it is", () => {
    assert.equal(inviteProblem(headers({})), null);
  });

  test("needs a From tag", () => {
    for (const from of ["<sip:a@h>", "<sip:a@h>;tag=", "<sip:a@h;tag=1>"]) {
      assert.equal(inviteProblem(headers({ from })).status, 400, from);
    }
  });

  test("needs From, To and an SDP offer", () => {
    assert.equal(inviteProblem(headers({ from: null })).status, 400);
    assert.equal(inviteProblem(headers({ to: null })).status, 400);
    assert.equal(inviteProblem({ ...headers({}), bodyLength: 0 }).status, 488);
  });

  test("may not carry a line break or other control character", () => {
    for (const name of ["call-id", "from", "to", "contact", "content-type", "record-route"]) {
      for (const bad of ["a\nVia: x", "a\rb", "a\0b"]) {
        assert.equal(inviteProblem(headers({ [name]: bad })).status, 400, `${name} ${bad}`);
      }
    }
    assert.equal(inviteProblem(headers({ "call-id": "a b" })).status, 400);
    assert.ok(isHeaderSafe("a\tb"));
  });

  test("stops at Max-Forwards 0", () => {
    assert.equal(inviteProblem(headers({ "max-forwards": "0" })).status, 483);
    assert.equal(inviteProblem(headers({ "max-forwards": "1" })), null);
    assert.equal(maxForwards("10"), 9);
    assert.equal(maxForwards(null), 69);
    assert.equal(maxForwards("junk"), 69);
    assert.equal(maxForwards("100000"), 254);
  });

  test("is admitted by the state of the call", () => {
    assert.equal(admitInvite(null, 1), null);
    assert.equal(admitInvite({ state: "inviting", cseq: 1 }, 2).status, 491);
    assert.equal(admitInvite({ state: "unacked", cseq: 1 }, 2).status, 491);
    assert.equal(admitInvite({ state: "active", cseq: 1 }, 2).status, 482);
    assert.equal(admitInvite({ state: "ended", cseq: 2 }, 2).status, 482);
    assert.equal(admitInvite({ state: "ended", cseq: 2 }, 3), null);
  });
});

describe("caller identity", () => {
  const identify = (from, source = "192.0.2.9:5060") => identifyCaller({ source, from }, config);
  const anonymous = { kind: "anonymous", name: null };

  test("a trunk source comes first, whatever From says", () => {
    assert.deepEqual(identify("<sip:alice@pbx.test>", "203.0.113.5:5060"), {
      kind: "trunk",
      name: "carrier",
    });
  });

  test("our domain, and every address form of it, must authenticate", () => {
    for (const host of [
      "pbx.test",
      "PBX.TEST.",
      "pbx.test:5080",
      "192.0.2.9",
      "127.0.0.1",
      "[2001:db8::1]:5060",
      "198.51.100.1",
    ]) {
      assert.deepEqual(identify(`"A" <sip:alice@${host}>;tag=1`), {
        kind: "user",
        name: "alice",
        aor: "alice@pbx.test",
      }, host);
    }
  });

  test("anyone else is anonymous", () => {
    for (const from of [
      "<sip:alice@evil.test>",
      "<sip:pbx.test>",
      "<tel:+15550000>",
      "nonsense",
      null,
    ]) {
      assert.deepEqual(identify(from), anonymous, String(from));
    }
  });

  test("refuses a user of ours too long to name a Registrar", () => {
    assert.equal(identify(`<sip:${"a".repeat(256)}@pbx.test>`).status, 400);
  });
});

test("only an authenticated user is in our domain on leg B", () => {
  const uri = (kind, from, name = "alice") => callerUri({ kind, name }, from, config);
  assert.equal(uri("user", "<sip:alice@192.0.2.1>"), "sip:alice@pbx.test");
  assert.equal(uri("trunk", "<sip:+1555@203.0.113.5>"), "sip:+1555@198.51.100.1:5062");
  assert.equal(uri("trunk", "<sip:203.0.113.5>"), "sip:anonymous@198.51.100.1:5062");
  assert.equal(uri("anonymous", "<sip:alice@evil.test:5070;x=y>"), "sip:alice@evil.test");
  assert.equal(uri("anonymous", "<tel:123>"), "sip:anonymous@anonymous.invalid");
  assert.equal(uri("anonymous", "<sip:a\\b@evil.test>"), "sip:anonymous@anonymous.invalid");
});

describe("the action of onInvite", () => {
  const user = { kind: "user", name: "alice" };
  const anonymous = { kind: "anonymous", name: null };
  const forward = (targets, media) => ({ action: "forward", targets, media });

  test("forwards, passthrough unless told otherwise", () => {
    assert.deepEqual(planAction(forward([{ user: "bob" }]), user), {
      action: "forward",
      targets: [{ user: "bob" }],
      media: "passthrough",
    });
  });

  test("closes trunks to an anonymous caller", () => {
    const trunk = { trunk: "carrier", number: "1" };
    assert.equal(planAction(forward([trunk]), anonymous).status, 403);
    assert.equal(planAction(forward([{ user: "bob" }, trunk]), anonymous).status, 403);
    assert.equal(planAction(forward(trunk), anonymous).status, 403);
    assert.equal(planAction(forward([trunk]), user).action, "forward");
    assert.equal(planAction(forward([trunk]), { kind: "trunk", name: "x" }).action, "forward");
    assert.equal(planAction(forward([trunk]), { kind: "surprise" }).status, 403);
  });

  test("answers with the options and onMedia of the action", () => {
    const onMedia = () => {};
    assert.deepEqual(planAction({ action: "answer", onMedia }, anonymous), {
      action: "answer",
      media: "answer",
      options: {},
      onMedia,
    });
    const options = { format: "encoded" };
    assert.equal(planAction({ action: "answer", media: options, onMedia }, user).options, options);
    // Without something to use the audio, or with a mode in place of options.
    for (const action of [{ action: "answer" }, { action: "answer", onMedia, media: "anchor" }]) {
      assert.equal(planAction(action, user).invalid, true);
    }
  });

  test("refuses what is not implemented", () => {
    assert.equal(planAction(forward([{ user: "bob" }], "anchor"), user).status, 501);
    assert.equal(planAction(forward([{ user: "bob" }], "answer"), user).status, 501);
    assert.equal(
      planAction(forward([{ user: "b" }], "anchor"), user, ["passthrough", "anchor"]).media,
      "anchor",
    );
  });

  test("answers 500 for anything that is not an action", () => {
    for (const action of [undefined, null, "reject", {}, forward([]), forward(undefined)]) {
      const plan = planAction(action, user);
      assert.deepEqual([plan.status, plan.invalid], [500, true], JSON.stringify(action));
    }
  });

  test("rejects with a final status and a one-line reason", () => {
    const reject = (status, reason) => planAction({ action: "reject", status, reason }, user);
    assert.deepEqual(reject(486, "Busy\r\nHere"), { status: 486, reason: "Busy  Here" });
    assert.deepEqual(reject(603), { status: 603, reason: "Rejected" });
    assert.deepEqual(reject(200, undefined), { status: 403, reason: "Forbidden" });
    assert.equal(reject("486").status, 403);
  });
});

describe("targets", () => {
  test("a trunk number cannot redirect or add to a URI", () => {
    assert.equal(numberUser("+1 (555)"), null);
    assert.equal(numberUser("+1(555)*#"), "+1(555)*%23");
    // Percent escapes could spell a number that the app did not see.
    for (const bad of ["1%39005551234", "%2B19005551234", "1%40evil"]) {
      assert.equal(numberUser(bad), null, bad);
    }
    for (const bad of ["1@evil.test", "1;x=y", "1>", "1\r\n", "", "1".repeat(65), 15550000]) {
      assert.equal(numberUser(bad), null, String(bad));
    }
  });

  test("a user names a Registrar only if it is a short URI user", () => {
    assert.equal(userAor("bob", "pbx.test"), "bob@pbx.test");
    for (const bad of [null, "", "a b", "a@b", "a".repeat(250)]) {
      assert.equal(userAor(bad, "pbx.test"), null, String(bad));
    }
  });

  test("a URI says where to send", () => {
    assert.deepEqual(uriCandidate("sip:a@example.test"), {
      uri: "sip:a@example.test",
      destination: "example.test:5060",
      transport: "udp",
    });
    assert.deepEqual(uriCandidate("sip:[::1]:5070;transport=TCP"), {
      uri: "sip:[::1]:5070;transport=TCP",
      destination: "[::1]:5070",
      transport: "tcp",
    });
    for (const bad of ["sips:a@h", "tel:1", "sip:a@h>x", "sip:a@h\0", undefined, 5]) {
      assert.equal(uriCandidate(bad), null, String(bad));
    }
  });
});

describe("a failed attempt", () => {
  const timeout = new Error("SIP client transaction 7 timed out");

  test("maps a status to the caller's response and the next step", () => {
    for (const [status, step, answer] of [
      [503, "candidate", 503],
      [404, "target", 404],
      [480, "target", 480],
      [486, "target", 486],
      [603, "stop", 603],
      [401, "stop", 502],
      [407, "stop", 502],
      [302, "stop", 502],
    ]) {
      const failure = attemptFailure(status, "x");
      assert.deepEqual([nextStep(failure.outcome), failure.status], [step, answer], `${status}`);
    }
    assert.equal(failureResponse(486, "Busy\nHere").reason, "Busy Here");
  });

  test("does not dial again after a timeout, but does after another error", () => {
    assert.equal(attemptFailure(timeout).status, 408);
    assert.equal(nextStep(attemptFailure(timeout).outcome), "stop");
    assert.equal(attemptFailure(new Error("invalid header")).status, 503);
    assert.equal(nextStep(attemptFailure(new Error("invalid header")).outcome), "candidate");
  });

  test("blames a gateway only for a 503", () => {
    assert.equal(gatewayReport(503), "fail");
    assert.equal(gatewayReport(200), "ok");
    assert.equal(gatewayReport(486), "ok");
    assert.equal(gatewayReport(timeout), "suspect");
    assert.equal(gatewayReport(new Error("invalid header")), null);
  });
});

test("a request is in a leg's dialog only with its Call-ID and both tags", () => {
  const call = {
    legs: {
      a: { callId: "c", remoteTag: "their", localTag: "our" },
      b: { callId: "b2b-1-c", remoteTag: null, localTag: "bleg-1" },
      // The leg that a transfer is calling.
      c: { callId: "b2b-2-c", remoteTag: "new", localTag: "bleg-2" },
    },
  };
  const match = (callId, from, to) =>
    matchLeg(call, { callId, from: `<sip:a@h>${from}`, to: `<sip:b@h>${to}` });
  assert.equal(match("c", ";tag=their", ";tag=our"), "a");
  assert.equal(match("b2b-1-c", "", ";tag=bleg-1"), "b");
  assert.equal(match("b2b-2-c", ";tag=new", ";tag=bleg-2"), "c");
  assert.equal(match("c", ";tag=other", ";tag=our"), null);
  assert.equal(match("c", ";tag=their", ";tag=other"), null);
  assert.equal(match("c", ";tag=our", ";tag=their"), null);
  assert.equal(match("d", ";tag=their", ";tag=our"), null);
  assert.equal(matchLeg(null, { callId: "c", from: "", to: "" }), null);
});

test("the record has the duration of an answered call only", () => {
  const call = {
    callId: "c",
    from: { kind: "user", name: "alice" },
    uri: "sip:bob@pbx.test",
    number: "bob",
    legs: { b: { uri: "sip:1@gw", trunk: "carrier", dialog: {} } },
    startedAt: 1000,
    answeredAt: 2000,
    endedAt: 4500,
    status: 200,
    reason: "caller hung up",
  };
  assert.equal(cdrOf(call).duration, 2.5);
  assert.deepEqual(cdrOf(call).target, { uri: "sip:1@gw", trunk: "carrier" });
  assert.equal(cdrOf({ ...call, answeredAt: null }).duration, 0);
  assert.equal(cdrOf({ ...call, legs: {} }).target, null);
});

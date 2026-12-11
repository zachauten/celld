import { DurableObject } from "cloudflare:workers";
import { SipRequest, send } from "celld:sip";

const MAX_CALL_DURATION_MS = 3600 * 1000; // 1 hour watchdog
const MAX_CALL_LOG_ENTRIES = 50;
const _encoder = new TextEncoder();

function generateHex(bytes = 4) {
  const randBytes = new Uint8Array(bytes);
  crypto.getRandomValues(randBytes);
  return Array.from(randBytes, (b) => b.toString(16).padStart(2, "0")).join("");
}

function extractSipUri(raw) {
  if (!raw) return "";
  const str = String(raw).trim();
  const angleMatch = str.match(/<([^>]+)>/);
  if (angleMatch) {
    return angleMatch[1].trim();
  }
  const semiIdx = str.indexOf(";");
  return (semiIdx >= 0 ? str.slice(0, semiIdx) : str).trim();
}

function extractUser(uriOrHeader) {
  if (!uriOrHeader) return "";
  const match = String(uriOrHeader).match(/sips?:([^@;>\s]+)@/i);
  return match ? match[1] : "";
}

function stripPort(hostPort) {
  const s = String(hostPort || "").trim();
  if (s.startsWith("[")) {
    const end = s.indexOf("]");
    return end >= 0 ? s.slice(0, end + 1) : s;
  }
  const colon = s.lastIndexOf(":");
  return colon > 0 ? s.slice(0, colon) : s;
}

function ensurePort(hostPort, defaultPort = 5060) {
  const s = String(hostPort || "").trim();
  if (!s) return `127.0.0.1:${defaultPort}`;
  if (s.startsWith("[")) {
    return /\]:\d+$/.test(s) ? s : `${s}:${defaultPort}`;
  }
  return /:\d+$/.test(s) ? s : `${s}:${defaultPort}`;
}

function extractHostPortFromUri(uri) {
  const cleaned = extractSipUri(uri)
    .replace(/^sips?:/i, "")
    .split(";")[0]
    .split("?")[0];
  const atIdx = cleaned.indexOf("@");
  const hostPart = atIdx >= 0 ? cleaned.slice(atIdx + 1) : cleaned;
  return ensurePort(hostPart, 5060);
}

function resolveContactHost(request, env) {
  return (
    (env && env.SIP_CONTACT_HOST) ||
    (request.peer && request.peer.localAddress) ||
    "127.0.0.1:5062"
  );
}

function resolveForwardTarget(request, env) {
  const rawTarget = String(
    request.headers.get("X-Forward-Target") ||
      (env && env.FORWARD_TARGET) ||
      "127.0.0.1:5060",
  ).trim();

  let bLegUri;
  let bLegDest;
  if (rawTarget.includes("@")) {
    const bare = extractSipUri(rawTarget);
    bLegUri = /^sips?:/i.test(bare) ? bare : `sip:${bare}`;
    bLegDest = extractHostPortFromUri(bLegUri);
  } else {
    const hostPort = ensurePort(
      extractSipUri(rawTarget).replace(/^sips?:/i, "").split(";")[0],
      5060,
    );
    bLegDest = hostPort;
    const dialedUser =
      extractUser(request.uri) || extractUser(request.headers.get("To"));
    bLegUri = dialedUser ? `sip:${dialedUser}@${hostPort}` : `sip:${hostPort}`;
  }

  const rawTransport = String((env && env.FORWARD_TRANSPORT) || "")
    .trim()
    .toLowerCase();
  const bLegTransport =
    rawTransport === "udp" || rawTransport === "tcp" ? rawTransport : undefined;

  return { bLegUri, bLegDest, bLegTransport };
}

function buildBLegFrom(aFrom, contactHost, bFromTag, forwardUser) {
  const host = stripPort(contactHost) || "127.0.0.1";
  const user =
    (forwardUser && String(forwardUser).trim()) ||
    extractUser(aFrom) ||
    "caller";
  return `<sip:${user}@${host}>;tag=${bFromTag}`;
}

function extractCSeqNumber(cseqHeader) {
  const match = String(cseqHeader || "").trim().match(/^(\d+)/);
  const parsed = match ? parseInt(match[1], 10) : 1;
  return Number.isFinite(parsed) && parsed > 0 ? parsed : 1;
}

function computeDurationSeconds(dialog, now) {
  const start = dialog.connectedAt || dialog.answeredAt || dialog.createdAt || now;
  return +(Math.max(0, now - start) / 1000).toFixed(3);
}

// ---------------------------------------------------------------------------
// SIP Digest Authentication (RFC 2617 / RFC 3261 §22.2)
// ---------------------------------------------------------------------------

async function hashHex(algorithm, input) {
  const norm = String(algorithm || "MD5")
    .toUpperCase()
    .replace(/-SESS$/, "");
  const subtleAlg = norm === "SHA-256" || norm === "SHA256" ? "SHA-256" : "MD5";
  const digest = await crypto.subtle.digest(subtleAlg, _encoder.encode(input));
  return Array.from(new Uint8Array(digest), (b) =>
    b.toString(16).padStart(2, "0"),
  ).join("");
}

function parseDigestChallenge(headerVal) {
  if (!headerVal) return null;
  const trimmed = String(headerVal).trim();
  if (!/^digest\s+/i.test(trimmed)) return null;
  const rest = trimmed.replace(/^digest\s+/i, "");
  const params = {};
  const pairRegex = /([a-zA-Z0-9_-]+)\s*=\s*(?:"([^"]*)"|([^,\s]+))/g;
  let match;
  while ((match = pairRegex.exec(rest)) !== null) {
    params[match[1].toLowerCase()] =
      match[2] !== undefined ? match[2] : match[3];
  }
  return params;
}

async function buildDigestAuthHeader({
  challengeHeader,
  username,
  password,
  method,
  uri,
}) {
  const params = parseDigestChallenge(challengeHeader);
  if (!params || !params.realm || !params.nonce) {
    return null;
  }

  const rawAlg = (params.algorithm || "MD5").toUpperCase();
  const isSess = rawAlg.endsWith("-SESS");

  let ha1 = await hashHex(rawAlg, `${username}:${params.realm}:${password}`);
  const ha2 = await hashHex(rawAlg, `${method}:${uri}`);

  const qopTokens = (params.qop || "")
    .split(",")
    .map((q) => q.trim().toLowerCase())
    .filter(Boolean);
  const useAuthQop = qopTokens.includes("auth");
  const cnonce = generateHex(4);
  const nc = "00000001";

  if (isSess) {
    ha1 = await hashHex(rawAlg, `${ha1}:${params.nonce}:${cnonce}`);
  }

  let response;
  if (useAuthQop) {
    response = await hashHex(
      rawAlg,
      `${ha1}:${params.nonce}:${nc}:${cnonce}:auth:${ha2}`,
    );
  } else {
    response = await hashHex(rawAlg, `${ha1}:${params.nonce}:${ha2}`);
  }

  const parts = [
    `username="${username}"`,
    `realm="${params.realm}"`,
    `nonce="${params.nonce}"`,
    `uri="${uri}"`,
    `response="${response}"`,
  ];
  if (params.algorithm) {
    parts.push(`algorithm=${params.algorithm}`);
  }
  if (params.opaque !== undefined) {
    parts.push(`opaque="${params.opaque}"`);
  }
  if (useAuthQop) {
    parts.push(`qop=auth`, `nc=${nc}`, `cnonce="${cnonce}"`);
  }

  return `Digest ${parts.join(", ")}`;
}

async function sendWithAuth(
  buildRequestForCSeq,
  initialCSeq,
  sendOpts,
  authConfig,
) {
  const initialReq = buildRequestForCSeq(initialCSeq, null);
  const res = await send(initialReq, sendOpts);

  if (
    (res.status === 401 || res.status === 407) &&
    authConfig &&
    authConfig.user &&
    authConfig.password
  ) {
    const challengeHeader =
      res.status === 401
        ? res.headers.get("WWW-Authenticate")
        : res.headers.get("Proxy-Authenticate");
    const headerValue = await buildDigestAuthHeader({
      challengeHeader,
      username: authConfig.user,
      password: authConfig.password,
      method: initialReq.method,
      uri: initialReq.uri,
    });
    if (headerValue) {
      const retryCSeq = initialCSeq + 1;
      const headerName =
        res.status === 401 ? "Authorization" : "Proxy-Authorization";
      const retryReq = buildRequestForCSeq(retryCSeq, {
        headerName,
        headerValue,
      });
      const retryRes = await send(retryReq, sendOpts);
      return { response: retryRes, cseqUsed: retryCSeq };
    }
  }

  return { response: res, cseqUsed: initialCSeq };
}

// ---------------------------------------------------------------------------
// Durable Objects
// ---------------------------------------------------------------------------

/**
 * CallForwarder Durable Object
 *
 * Stateful B2BUA correlating an A-leg dialog (caller <-> celld) with a B-leg
 * dialog (celld <-> downstream target) in SQLite storage.
 */
export class CallForwarder extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.dialog = null;
  }

  async _loadDialog() {
    if (!this.dialog) {
      this.dialog = await this.ctx.storage.get("dialog");
    }
    return this.dialog;
  }

  async _saveDialog(dialog) {
    this.dialog = dialog;
    await this.ctx.storage.put("dialog", dialog);
  }

  _authConfig() {
    return {
      user: (this.env && this.env.FORWARD_USER) || "",
      password: (this.env && this.env.FORWARD_PASSWORD) || "",
    };
  }

  _recordLog(dialog) {
    if (!this.env || !this.env.CALL_LOG) return;
    const regId = this.env.CALL_LOG.idFromName("global");
    const regStub = this.env.CALL_LOG.get(regId);
    const summary = {
      callId: dialog.aLegCallId,
      bLegCallId: dialog.bLegCallId,
      from: dialog.aLegFrom,
      targetUri: dialog.bLegUri,
      status: dialog.status,
      createdAt: dialog.createdAt,
      answeredAt: dialog.answeredAt,
      connectedAt: dialog.connectedAt,
      endedAt: dialog.endedAt,
      durationSeconds: dialog.durationSeconds,
      terminationReason: dialog.terminationReason,
    };
    this.ctx.waitUntil(regStub.record(summary));
  }

  async sip(request) {
    const method = request.method;
    const callId = request.headers.get("Call-ID") || "";
    const isBLeg = callId.startsWith("b2b-");
    const cseq = request.headers.get("CSeq") || `1 ${method}`;

    if (method === "OPTIONS") {
      return request.createResponse(200, "OK", {
        Allow: "INVITE, ACK, CANCEL, BYE, OPTIONS, INFO, REGISTER",
      });
    }

    let dialog = await this._loadDialog();

    // -----------------------------------------------------------------------
    // 1. INVITE (Initial call setup or in-dialog re-INVITE)
    // -----------------------------------------------------------------------
    if (method === "INVITE") {
      if (!dialog) {
        if (isBLeg) {
          return request.createResponse(481, "Call/Transaction Does Not Exist");
        }

        // Send immediate 100 Trying to suppress caller UDP retransmissions
        if (request.txId) {
          await request.reply(100, "Trying").catch(() => {});
        }

        const now = Date.now();
        const target = resolveForwardTarget(request, this.env);
        const contactHost = resolveContactHost(request, this.env);
        const authConfig = this._authConfig();

        const aLegFrom = request.headers.get("From") || "<sip:caller@127.0.0.1>";
        let aLegTo = request.headers.get("To") || `<${request.uri}>`;
        const aLocalTag = `cf-${generateHex(4)}`;
        if (!aLegTo.toLowerCase().includes(";tag=")) {
          aLegTo = `${aLegTo};tag=${aLocalTag}`;
        }

        const bLegCallId = `b2b-${callId}`;
        const bFromTag = `b2b-${generateHex(4)}`;
        const bLegFrom = buildBLegFrom(
          aLegFrom,
          contactHost,
          bFromTag,
          authConfig.user,
        );
        const initialCSeq = extractCSeqNumber(cseq);
        const contentType = request.headers.get("Content-Type");
        const sendOpts = {
          destination: target.bLegDest,
          ...(target.bLegTransport ? { transport: target.bLegTransport } : {}),
        };

        let bRes;
        let cseqUsed = initialCSeq;
        try {
          const result = await sendWithAuth(
            (seqNum, authHdr) => {
              const headers = {
                From: bLegFrom,
                To: `<${target.bLegUri}>`,
                "Call-ID": bLegCallId,
                CSeq: `${seqNum} INVITE`,
                "Max-Forwards": "70",
                Contact: `<sip:b2bua@${contactHost}>`,
                "User-Agent": "celld-sip-call-forward/1.0",
              };
              if (request.body.byteLength > 0) {
                headers["Content-Type"] = contentType || "application/sdp";
              }
              if (authHdr) {
                headers[authHdr.headerName] = authHdr.headerValue;
              }
              return new SipRequest("INVITE", target.bLegUri, {
                headers,
                body: request.body,
              });
            },
            initialCSeq,
            sendOpts,
            authConfig,
          );
          bRes = result.response;
          cseqUsed = result.cseqUsed;
        } catch (err) {
          const msg = err && err.message ? err.message : String(err);
          const isTimeout = msg.toLowerCase().includes("timed out");
          const failStatus = isTimeout ? 504 : 502;
          const failReason = isTimeout ? "Server Time-out" : "Bad Gateway";
          const failedDialog = {
            aLegCallId: callId,
            bLegCallId,
            aLegFrom,
            aLegTo,
            bLegUri: target.bLegUri,
            bLegDest: target.bLegDest,
            status: `FAILED_${failStatus}`,
            createdAt: now,
            answeredAt: null,
            connectedAt: null,
            endedAt: Date.now(),
            durationSeconds: 0,
            terminationReason: msg,
          };
          await this._saveDialog(failedDialog);
          this._recordLog(failedDialog);
          return request.createResponse(failStatus, failReason, {
            To: aLegTo,
          });
        }

        const bLegTo = bRes.headers.get("To") || `<${target.bLegUri}>`;
        const bLegContact =
          extractSipUri(bRes.headers.get("Contact")) || target.bLegUri;
        const finishedAt = Date.now();

        dialog = {
          aLegCallId: callId,
          aLegFrom,
          aLegTo,
          aLegContact: extractSipUri(request.headers.get("Contact")) || "",
          aLegRemoteAddress: request.remoteAddress,
          aLegTransport: request.transport,
          aLegCSeq: initialCSeq,
          bLegCallId,
          bLegUri: target.bLegUri,
          bLegDest: target.bLegDest,
          bLegTransport: target.bLegTransport || null,
          bLegFrom,
          bLegTo,
          bLegContact,
          bLegCSeq: cseqUsed,
          bLegInviteCSeq: cseqUsed,
          contactHost,
          status: bRes.ok ? "ANSWERED" : `FAILED_${bRes.status}`,
          createdAt: now,
          answeredAt: bRes.ok ? finishedAt : null,
          connectedAt: null,
          endedAt: bRes.ok ? null : finishedAt,
          durationSeconds: 0,
          terminationReason: bRes.ok
            ? null
            : `Downstream ${bRes.status} ${bRes.reason}`,
        };

        if (bRes.ok) {
          await Promise.all([
            this._saveDialog(dialog),
            this.ctx.storage.setAlarm(finishedAt + MAX_CALL_DURATION_MS),
          ]);
        } else {
          await this._saveDialog(dialog);
        }
        this._recordLog(dialog);

        const respHeaders = {
          To: dialog.aLegTo,
          Allow: "INVITE, ACK, CANCEL, BYE, OPTIONS, INFO, REGISTER",
        };
        if (bRes.ok) {
          respHeaders.Contact = `<sip:b2bua@${contactHost}>`;
        }
        if (bRes.body.byteLength > 0) {
          respHeaders["Content-Type"] =
            bRes.headers.get("Content-Type") || "application/sdp";
        }
        return request.createResponse(
          bRes.status,
          bRes.reason,
          respHeaders,
          bRes.body,
        );
      }

      // In-dialog re-INVITE (A-leg -> B-leg or B-leg -> A-leg)
      if (!isBLeg) {
        dialog.bLegCSeq = (dialog.bLegCSeq || 1) + 1;
        const nextSeq = dialog.bLegCSeq;
        const sendOpts = {
          destination: dialog.bLegDest,
          ...(dialog.bLegTransport ? { transport: dialog.bLegTransport } : {}),
        };
        const targetUri = dialog.bLegContact || dialog.bLegUri;
        const contentType = request.headers.get("Content-Type");

        const { response: bRes, cseqUsed } = await sendWithAuth(
          (seqNum, authHdr) => {
            const headers = {
              From: dialog.bLegFrom,
              To: dialog.bLegTo,
              "Call-ID": dialog.bLegCallId,
              CSeq: `${seqNum} INVITE`,
              "Max-Forwards": "70",
              Contact: `<sip:b2bua@${dialog.contactHost}>`,
            };
            if (request.body.byteLength > 0) {
              headers["Content-Type"] = contentType || "application/sdp";
            }
            if (authHdr) {
              headers[authHdr.headerName] = authHdr.headerValue;
            }
            return new SipRequest("INVITE", targetUri, {
              headers,
              body: request.body,
            });
          },
          nextSeq,
          sendOpts,
          this._authConfig(),
        );
        dialog.bLegCSeq = cseqUsed;
        dialog.bLegInviteCSeq = cseqUsed;
        await this._saveDialog(dialog);

        const respHeaders = {
          To: dialog.aLegTo,
          Contact: `<sip:b2bua@${dialog.contactHost}>`,
        };
        if (bRes.body.byteLength > 0) {
          respHeaders["Content-Type"] =
            bRes.headers.get("Content-Type") || "application/sdp";
        }
        return request.createResponse(
          bRes.status,
          bRes.reason,
          respHeaders,
          bRes.body,
        );
      }

      // B-leg -> A-leg re-INVITE
      dialog.aLegCSeq = (dialog.aLegCSeq || 1) + 1;
      const aTargetUri =
        dialog.aLegContact || extractSipUri(dialog.aLegFrom) || request.uri;
      const aHeaders = {
        From: dialog.aLegTo,
        To: dialog.aLegFrom,
        "Call-ID": dialog.aLegCallId,
        CSeq: `${dialog.aLegCSeq} INVITE`,
        "Max-Forwards": "70",
        Contact: `<sip:b2bua@${dialog.contactHost}>`,
      };
      if (request.body.byteLength > 0) {
        aHeaders["Content-Type"] =
          request.headers.get("Content-Type") || "application/sdp";
      }
      const aRes = await send(
        new SipRequest("INVITE", aTargetUri, {
          headers: aHeaders,
          body: request.body,
        }),
        {
          destination: dialog.aLegRemoteAddress,
          transport: dialog.aLegTransport,
        },
      );
      await this._saveDialog(dialog);

      const bHeaders = {
        To: dialog.bLegFrom,
        Contact: `<sip:b2bua@${dialog.contactHost}>`,
      };
      if (aRes.body.byteLength > 0) {
        bHeaders["Content-Type"] =
          aRes.headers.get("Content-Type") || "application/sdp";
      }
      return request.createResponse(
        aRes.status,
        aRes.reason,
        bHeaders,
        aRes.body,
      );
    }

    // -----------------------------------------------------------------------
    // 2. ACK (Completes 2xx INVITE 3-way handshake)
    // -----------------------------------------------------------------------
    if (method === "ACK") {
      if (!dialog) return;

      if (!isBLeg) {
        const ackUri = dialog.bLegContact || dialog.bLegUri;
        const headers = {
          From: dialog.bLegFrom,
          To: dialog.bLegTo,
          "Call-ID": dialog.bLegCallId,
          CSeq: `${dialog.bLegInviteCSeq || dialog.bLegCSeq || 1} ACK`,
          "Max-Forwards": "70",
        };
        if (request.body.byteLength > 0) {
          headers["Content-Type"] =
            request.headers.get("Content-Type") || "application/sdp";
        }
        await send(
          new SipRequest("ACK", ackUri, { headers, body: request.body }),
          {
            destination: dialog.bLegDest,
            ...(dialog.bLegTransport ? { transport: dialog.bLegTransport } : {}),
          },
        );
        dialog.status = "ACTIVE";
        dialog.connectedAt = dialog.connectedAt || Date.now();
        await this._saveDialog(dialog);
        this._recordLog(dialog);
        return;
      }

      const aAckUri = dialog.aLegContact || extractSipUri(dialog.aLegFrom);
      if (aAckUri) {
        const headers = {
          From: dialog.aLegTo,
          To: dialog.aLegFrom,
          "Call-ID": dialog.aLegCallId,
          CSeq: `${dialog.aLegCSeq || 1} ACK`,
          "Max-Forwards": "70",
        };
        if (request.body.byteLength > 0) {
          headers["Content-Type"] =
            request.headers.get("Content-Type") || "application/sdp";
        }
        await send(
          new SipRequest("ACK", aAckUri, { headers, body: request.body }),
          {
            destination: dialog.aLegRemoteAddress,
            transport: dialog.aLegTransport,
          },
        );
      }
      return;
    }

    // -----------------------------------------------------------------------
    // 3. BYE (Bidirectional call teardown)
    // -----------------------------------------------------------------------
    if (method === "BYE") {
      if (!dialog || dialog.status === "TERMINATED") {
        return request.createResponse(481, "Call/Transaction Does Not Exist");
      }

      const now = Date.now();

      if (!isBLeg) {
        dialog.bLegCSeq = (dialog.bLegCSeq || 1) + 1;
        const byeUri = dialog.bLegContact || dialog.bLegUri;
        const sendOpts = {
          destination: dialog.bLegDest,
          ...(dialog.bLegTransport ? { transport: dialog.bLegTransport } : {}),
        };
        let bRes;
        try {
          const result = await sendWithAuth(
            (seqNum, authHdr) => {
              const headers = {
                From: dialog.bLegFrom,
                To: dialog.bLegTo,
                "Call-ID": dialog.bLegCallId,
                CSeq: `${seqNum} BYE`,
                "Max-Forwards": "70",
              };
              if (authHdr) {
                headers[authHdr.headerName] = authHdr.headerValue;
              }
              return new SipRequest("BYE", byeUri, { headers });
            },
            dialog.bLegCSeq,
            sendOpts,
            this._authConfig(),
          );
          bRes = result.response;
          dialog.bLegCSeq = result.cseqUsed;
        } catch {
          bRes = { status: 200, reason: "OK" };
        }

        dialog.status = "TERMINATED";
        dialog.endedAt = now;
        dialog.durationSeconds = computeDurationSeconds(dialog, now);
        dialog.terminationReason = "Caller Hangup (BYE)";

        await Promise.all([
          this._saveDialog(dialog),
          this.ctx.storage.deleteAlarm(),
        ]);
        this._recordLog(dialog);

        return request.createResponse(bRes.status, bRes.reason, {
          To: dialog.aLegTo,
          Contact: `<sip:b2bua@${dialog.contactHost}>`,
        });
      }

      // B-leg (echo server) initiated BYE -> tear down A-leg
      dialog.aLegCSeq = (dialog.aLegCSeq || 1) + 1;
      const aByeUri = dialog.aLegContact || extractSipUri(dialog.aLegFrom);
      if (aByeUri) {
        await send(
          new SipRequest("BYE", aByeUri, {
            headers: {
              From: dialog.aLegTo,
              To: dialog.aLegFrom,
              "Call-ID": dialog.aLegCallId,
              CSeq: `${dialog.aLegCSeq} BYE`,
              "Max-Forwards": "70",
            },
          }),
          {
            destination: dialog.aLegRemoteAddress,
            transport: dialog.aLegTransport,
          },
        ).catch(() => {});
      }

      dialog.status = "TERMINATED";
      dialog.endedAt = now;
      dialog.durationSeconds = computeDurationSeconds(dialog, now);
      dialog.terminationReason = "Remote Hangup (BYE)";

      await Promise.all([
        this._saveDialog(dialog),
        this.ctx.storage.deleteAlarm(),
      ]);
      this._recordLog(dialog);

      return request.createResponse(200, "OK", {
        To: dialog.bLegFrom,
      });
    }

    // -----------------------------------------------------------------------
    // 4. INFO (In-dialog DTMF / signaling relay)
    // -----------------------------------------------------------------------
    if (method === "INFO") {
      if (!dialog || dialog.status === "TERMINATED") {
        return request.createResponse(481, "Call/Transaction Does Not Exist");
      }

      if (!isBLeg) {
        dialog.bLegCSeq = (dialog.bLegCSeq || 1) + 1;
        const infoUri = dialog.bLegContact || dialog.bLegUri;
        const contentType = request.headers.get("Content-Type");
        const { response: bRes, cseqUsed } = await sendWithAuth(
          (seqNum, authHdr) => {
            const headers = {
              From: dialog.bLegFrom,
              To: dialog.bLegTo,
              "Call-ID": dialog.bLegCallId,
              CSeq: `${seqNum} INFO`,
              "Max-Forwards": "70",
            };
            if (contentType) headers["Content-Type"] = contentType;
            if (authHdr) headers[authHdr.headerName] = authHdr.headerValue;
            return new SipRequest("INFO", infoUri, {
              headers,
              body: request.body,
            });
          },
          dialog.bLegCSeq,
          {
            destination: dialog.bLegDest,
            ...(dialog.bLegTransport ? { transport: dialog.bLegTransport } : {}),
          },
          this._authConfig(),
        );
        dialog.bLegCSeq = cseqUsed;
        await this._saveDialog(dialog);
        return request.createResponse(bRes.status, bRes.reason, {
          To: dialog.aLegTo,
        });
      }

      dialog.aLegCSeq = (dialog.aLegCSeq || 1) + 1;
      const aInfoUri = dialog.aLegContact || extractSipUri(dialog.aLegFrom);
      const aHeaders = {
        From: dialog.aLegTo,
        To: dialog.aLegFrom,
        "Call-ID": dialog.aLegCallId,
        CSeq: `${dialog.aLegCSeq} INFO`,
        "Max-Forwards": "70",
      };
      const contentType = request.headers.get("Content-Type");
      if (contentType) aHeaders["Content-Type"] = contentType;
      const aRes = await send(
        new SipRequest("INFO", aInfoUri, {
          headers: aHeaders,
          body: request.body,
        }),
        {
          destination: dialog.aLegRemoteAddress,
          transport: dialog.aLegTransport,
        },
      );
      await this._saveDialog(dialog);
      return request.createResponse(aRes.status, aRes.reason, {
        To: dialog.bLegFrom,
      });
    }

    // -----------------------------------------------------------------------
    // 5. CANCEL (Fallback if CANCEL reaches DO after transaction layer)
    // -----------------------------------------------------------------------
    if (method === "CANCEL") {
      if (!dialog) {
        return request.createResponse(481, "Call/Transaction Does Not Exist");
      }
      if (dialog.status !== "TERMINATED" && dialog.status !== "CANCELLED") {
        dialog.status = "CANCELLED";
        dialog.endedAt = Date.now();
        dialog.terminationReason = "Caller Cancelled";
        await Promise.all([
          this._saveDialog(dialog),
          this.ctx.storage.deleteAlarm(),
        ]);
        this._recordLog(dialog);
      }
      return request.createResponse(200, "OK");
    }

    return request.createResponse(405, "Method Not Allowed");
  }

  async alarm() {
    const dialog = await this._loadDialog();
    if (
      dialog &&
      dialog.status !== "TERMINATED" &&
      dialog.status !== "CANCELLED"
    ) {
      const now = Date.now();
      dialog.status = "TERMINATED";
      dialog.endedAt = now;
      dialog.durationSeconds = computeDurationSeconds(dialog, now);
      dialog.terminationReason = "Watchdog Timeout";
      await this._saveDialog(dialog);
      this._recordLog(dialog);
    }
  }

  async fetch() {
    const dialog = await this._loadDialog();
    if (!dialog) {
      return Response.json({ error: "Call dialog not found" }, { status: 404 });
    }
    return Response.json({ dialog });
  }
}

/**
 * CallLog Durable Object
 *
 * Stores the most recent 50 forwarded calls for HTTP inspection via GET /calls.
 */
export class CallLog extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
  }

  async record(summary) {
    const calls = (await this.ctx.storage.get("calls")) || [];
    const filtered = calls.filter((c) => c.callId !== summary.callId);
    const updated = [summary, ...filtered].slice(0, MAX_CALL_LOG_ENTRIES);
    await this.ctx.storage.put("calls", updated);
  }

  async fetch() {
    const calls = (await this.ctx.storage.get("calls")) || [];
    return Response.json({
      service: "sip-call-forward",
      count: calls.length,
      calls,
    });
  }
}

export default {
  async sip(request, env) {
    const callId = request.headers.get("Call-ID") || "";
    console.log(
      `[sip-call-forward] ${request.method} ${request.uri} call-id=${callId || "-"} from=${request.remoteAddress}`,
    );

    if (request.method === "OPTIONS") {
      return request.createResponse(200, "OK", {
        Allow: "INVITE, ACK, CANCEL, BYE, OPTIONS, INFO, REGISTER",
      });
    }

    if (request.method === "REGISTER") {
      const contactHost = resolveContactHost(request, env);
      const contact =
        request.headers.get("Contact") || `<sip:user@${contactHost}>`;
      const expires = request.headers.get("Expires") || "3600";
      return request.createResponse(200, "OK", {
        Contact: contact,
        Expires: expires,
      });
    }

    if (!callId) {
      return request.createResponse(
        400,
        "Bad Request",
        {},
        "Missing Call-ID header\r\n",
      );
    }

    const canonicalCallId = callId.startsWith("b2b-")
      ? callId.slice(4)
      : callId;
    const id = env.CALL_FORWARDER.idFromName(canonicalCallId);
    return env.CALL_FORWARDER.get(id).sip(request);
  },

  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/calls") {
      const id = env.CALL_LOG.idFromName("global");
      return env.CALL_LOG.get(id).fetch(request);
    }

    const callMatch = url.pathname.match(/^\/calls\/([^/]+)$/);
    if (callMatch) {
      const callId = decodeURIComponent(callMatch[1]);
      const id = env.CALL_FORWARDER.idFromName(callId);
      return env.CALL_FORWARDER.get(id).fetch(request);
    }

    return Response.json({
      name: "sip-call-forward",
      description: "Stateful SIP B2BUA call forwarder backed by Durable Objects",
      config: {
        forwardTarget: (env && env.FORWARD_TARGET) || "127.0.0.1:5060",
        forwardTransport: (env && env.FORWARD_TRANSPORT) || "auto",
        authConfigured: Boolean(
          env && env.FORWARD_USER && env.FORWARD_PASSWORD,
        ),
      },
      endpoints: {
        "GET /": "Service status and forwarding configuration",
        "GET /calls": "Recent forwarded calls",
        "GET /calls/:callId": "Detailed A-leg/B-leg dialog state",
      },
    });
  },
};

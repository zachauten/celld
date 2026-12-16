import { TenantRegistry, normalizeDid } from "./tenant_registry.js";
import { FrontDeskCall } from "./call_session.js";
import { SpritesClient } from "./sprites.js";
import { renderDashboardHtml } from "./ui.js";

export { TenantRegistry, FrontDeskCall };

const ALLOW = "INVITE, ACK, CANCEL, BYE, OPTIONS, REGISTER";

async function readJsonBody(request) {
  const text = await request.text();
  if (!text.trim()) return {};
  return JSON.parse(text);
}

function jsonError(message, status = 400) {
  return Response.json({ error: message }, { status });
}

export default {
  async sip(request, env) {
    const callId = request.headers.get("Call-ID") || "";
    console.log("[sip-front-desk.sip]", request.method, request.uri, {
      remote: request.peer?.remoteAddress,
      callId,
    });

    if (request.method === "OPTIONS") {
      return request.createResponse(200, "OK", { Allow: ALLOW });
    }

    if (request.method === "REGISTER") {
      const contactHost = request.peer?.localAddress || "127.0.0.1:5060";
      const contact = request.headers.get("Contact") || `<sip:user@${contactHost}>`;
      const expires = request.headers.get("Expires") || "3600";
      return request.createResponse(200, "OK", {
        Contact: contact,
        Expires: expires,
        Allow: ALLOW,
      });
    }

    if (!callId) {
      return request.createResponse(400, "Bad Request", {}, "Missing Call-ID\r\n");
    }

    // Correlate both A-leg (<callId>) and B-leg (b2b-<callId>) to the same Call DO
    const rootCallId = callId.startsWith("b2b-") ? callId.slice(4) : callId;
    const stub = env.CALLS.getByName(rootCallId);
    return await stub.sip(request);
  },

  async fetch(request, env) {
    const url = new URL(request.url);
    const path = url.pathname.replace(/\/+$/, "") || "/";
    const method = request.method.toUpperCase();
    const registry = env.TENANTS.getByName("global");
    const sprites = new SpritesClient(env);

    try {
      if (method === "GET" && path === "/") {
        return new Response(renderDashboardHtml(), {
          headers: { "Content-Type": "text/html; charset=utf-8" },
        });
      }

      if (method === "GET" && path === "/api/status") {
        return Response.json({
          app: "sip-front-desk",
          spriteMode: sprites.mode,
          spritesApiBase: sprites.baseUrl,
          hasGeminiApiKey: Boolean((env.GEMINI_API_KEY || "").trim()),
          defaultModel: env.GEMINI_MODEL || "gemini-2.5-flash-native-audio-preview-12-2025",
          defaultVoice: env.GEMINI_VOICE || "Aoede",
        });
      }

      if (method === "GET" && path === "/api/tenants") {
        const tenants = await registry.listTenants();
        return Response.json({ tenants, spriteMode: sprites.mode });
      }

      if (method === "GET" && path === "/api/calls") {
        const did = url.searchParams.get("did") || null;
        const limit = Number(url.searchParams.get("limit") || 30);
        const calls = await registry.listCalls(did, limit);
        return Response.json({ calls });
      }

      const callMatch = path.match(/^\/api\/calls\/([^/]+)$/);
      if (method === "GET" && callMatch) {
        const callId = decodeURIComponent(callMatch[1]);
        return await env.CALLS.getByName(callId).fetch(request);
      }

      const tenantCallsMatch = path.match(/^\/api\/tenants\/([^/]+)\/calls$/);
      if (method === "GET" && tenantCallsMatch) {
        const did = normalizeDid(decodeURIComponent(tenantCallsMatch[1]));
        const limit = Number(url.searchParams.get("limit") || 30);
        const calls = await registry.listCalls(did, limit);
        return Response.json({ did, calls });
      }

      const spriteActionMatch = path.match(/^\/api\/tenants\/([^/]+)\/sprite\/(ensure|seed|exec|checkpoint|restore)$/);
      if (method === "POST" && spriteActionMatch) {
        const did = normalizeDid(decodeURIComponent(spriteActionMatch[1]));
        const action = spriteActionMatch[2];
        const tenant = await registry.getTenantByDid(did, { fallbackDefault: false });
        if (!tenant) return jsonError(`Tenant DID '${did}' not found`, 404);
        const body = await readJsonBody(request);

        if (action === "ensure") {
          const res = await sprites.ensureSprite(tenant.spriteName, body.config || {});
          return Response.json(res);
        }

        if (action === "seed") {
          const res = await sprites.seedDemoWorkspace(tenant.spriteName);
          return Response.json(res);
        }

        if (action === "exec") {
          if (body.tool) {
            const res = await sprites.runBackofficeTool(
              tenant.spriteName,
              body.tool,
              body.params || {},
              (t, p) => registry.simulateBackofficeTool(tenant.did, t, p),
            );
            return Response.json(res);
          }
          if (body.command) {
            const res = await sprites.runBackofficeTool(
              tenant.spriteName,
              "custom_command",
              { command: body.command },
              (t, p) => registry.simulateBackofficeTool(tenant.did, t, p),
            );
            return Response.json(res);
          }
          return jsonError("Provide either 'tool' or 'command' in request body", 400);
        }

        if (action === "checkpoint") {
          const comment = String(body.comment || `Checkpoint for ${tenant.did}`);
          const res = await sprites.checkpoint(tenant.spriteName, comment);
          await registry.setActiveCheckpoint(tenant.did, res.checkpointId, comment);
          return Response.json(res);
        }

        if (action === "restore") {
          const checkpointId = String(body.checkpointId || tenant.activeCheckpointId || "").trim();
          if (!checkpointId) {
            return jsonError("No checkpointId provided and no active checkpoint recorded", 400);
          }
          const res = await sprites.restore(tenant.spriteName, checkpointId);
          await registry.setActiveCheckpoint(tenant.did, checkpointId, "Restored checkpoint");
          return Response.json(res);
        }
      }

      const tenantMatch = path.match(/^\/api\/tenants\/([^/]+)$/);
      if (tenantMatch) {
        const did = normalizeDid(decodeURIComponent(tenantMatch[1]));
        if (method === "GET") {
          const tenant = await registry.getTenantByDid(did, { fallbackDefault: false });
          if (!tenant) return jsonError(`Tenant DID '${did}' not found`, 404);
          const [checkpoints, calls, callbacks] = await Promise.all([
            registry.listCheckpoints(did),
            registry.listCalls(did, 15),
            registry.listCallbacks(did),
          ]);
          return Response.json({ tenant, checkpoints, calls, callbacks, spriteMode: sprites.mode });
        }
        if (method === "PUT" || method === "POST") {
          const body = await readJsonBody(request);
          const tenant = await registry.upsertTenant(did, body);
          return Response.json({ tenant });
        }
        if (method === "DELETE") {
          const res = await registry.deleteTenant(did);
          return Response.json(res);
        }
      }

      return jsonError("Not Found", 404);
    } catch (err) {
      console.error("[sip-front-desk.fetch] ERROR:", err);
      return jsonError(String(err?.message || err), 500);
    }
  },
};

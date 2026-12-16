export function renderDashboardHtml() {
  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>celld Carrier AI Front Desk</title>
  <style>
    :root {
      color-scheme: dark;
      --bg: #0b1020;
      --panel: #131a2e;
      --border: #25304d;
      --text: #e6ecff;
      --muted: #93a2c7;
      --accent: #5b9dff;
      --ok: #3ddc97;
      --warn: #f7b955;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.45;
    }
    header {
      padding: 18px 24px;
      border-bottom: 1px solid var(--border);
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 12px;
    }
    header h1 { margin: 0; font-size: 18px; }
    .badges { display: flex; gap: 8px; flex-wrap: wrap; }
    .badge {
      font-size: 12px;
      padding: 4px 10px;
      border-radius: 999px;
      border: 1px solid var(--border);
      background: var(--panel);
      color: var(--muted);
    }
    .badge.ok { border-color: #246b50; color: var(--ok); }
    .badge.warn { border-color: #6b5224; color: var(--warn); }
    main {
      max-width: 1200px;
      margin: 0 auto;
      padding: 20px 24px 48px;
      display: grid;
      grid-template-columns: 360px 1fr;
      gap: 20px;
    }
    @media (max-width: 900px) {
      main { grid-template-columns: 1fr; }
    }
    .card {
      background: var(--panel);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 16px;
      margin-bottom: 16px;
    }
    .card h2 {
      margin: 0 0 12px;
      font-size: 15px;
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    label { display: block; font-size: 12px; color: var(--muted); margin: 8px 0 4px; }
    input, textarea, select {
      width: 100%;
      background: #0c1222;
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 8px 10px;
      font-size: 13px;
      font-family: inherit;
    }
    textarea { min-height: 76px; resize: vertical; }
    .row { display: flex; gap: 8px; flex-wrap: wrap; margin-top: 10px; }
    button {
      background: var(--accent);
      color: #071024;
      border: 0;
      border-radius: 6px;
      padding: 7px 12px;
      font-size: 12px;
      font-weight: 600;
      cursor: pointer;
    }
    button.secondary {
      background: #1d2744;
      color: var(--text);
      border: 1px solid var(--border);
    }
    .tenant-item {
      padding: 10px;
      border: 1px solid var(--border);
      border-radius: 8px;
      margin-bottom: 8px;
      cursor: pointer;
    }
    .tenant-item.active { border-color: var(--accent); background: #182342; }
    .muted { color: var(--muted); font-size: 12px; }
    pre {
      background: #090e1c;
      border: 1px solid var(--border);
      border-radius: 6px;
      padding: 10px;
      font-size: 12px;
      overflow: auto;
      max-height: 240px;
      margin: 8px 0 0;
    }
    table { width: 100%; border-collapse: collapse; font-size: 12px; }
    th, td { text-align: left; padding: 8px; border-bottom: 1px solid var(--border); vertical-align: top; }
    th { color: var(--muted); font-weight: 600; }
  </style>
</head>
<body>
  <header>
    <h1>celld Carrier AI Front Desk &amp; Back-Office Worker</h1>
    <div class="badges" id="statusBadges"></div>
  </header>
  <main>
    <section>
      <div class="card">
        <h2>Provisioned DIDs <button class="secondary" onclick="newTenant()">+ New DID</button></h2>
        <div id="tenantList">Loading...</div>
      </div>

      <div class="card">
        <h2>Edit Tenant DID</h2>
        <label>DID / SIP Username (dial sip:&lt;did&gt;@host:5060)</label>
        <input id="fDid" placeholder="acme" />
        <label>Company Name</label>
        <input id="fCompany" placeholder="Acme Telecom Supply" />
        <label>Fly.io Sprite Name</label>
        <input id="fSprite" placeholder="frontdesk-acme" />
        <label>Human Transfer SIP URI</label>
        <input id="fTransfer" placeholder="sip:echo@127.0.0.1:5070" />
        <label>Gemini Voice</label>
        <input id="fVoice" placeholder="Aoede" />
        <label>System Instruction</label>
        <textarea id="fPrompt"></textarea>
        <label>Greeting</label>
        <input id="fGreeting" />
        <div class="row">
          <button onclick="saveTenant()">Save DID Tenant</button>
          <button class="secondary" onclick="refreshAll()">Refresh</button>
        </div>
      </div>
    </section>

    <section>
      <div class="card">
        <h2>Fly.io Sprite Sandbox Controls <span class="muted" id="activeCheckpointLabel"></span></h2>
        <div class="row">
          <button onclick="spriteAction('seed')">Seed Back-Office Tools</button>
          <button class="secondary" onclick="runDemoTool('lookup_order', {order_id: '1042'})">Test lookup_order(1042)</button>
          <button class="secondary" onclick="runDemoTool('generate_quote', {plan: 'business', seats: 25})">Test generate_quote(25)</button>
          <button class="secondary" onclick="spriteAction('checkpoint', {comment: 'Portal snapshot'})">Checkpoint</button>
          <button class="secondary" onclick="spriteAction('restore', {})">Restore Latest</button>
        </div>
        <pre id="spriteOutput">Select a DID and run a Sprite action to inspect output.</pre>
      </div>

      <div class="card">
        <h2>Recent Calls &amp; Tool Audits <button class="secondary" onclick="loadCalls()">Reload</button></h2>
        <table>
          <thead>
            <tr>
              <th>Call-ID</th>
              <th>DID</th>
              <th>Status</th>
              <th>Duration</th>
              <th>Tools / Transfer</th>
            </tr>
          </thead>
          <tbody id="callsBody">
            <tr><td colspan="5" class="muted">Loading calls...</td></tr>
          </tbody>
        </table>
      </div>
    </section>
  </main>

  <script>
    let tenants = [];
    let selectedDid = "acme";

    async function api(path, opts = {}) {
      const res = await fetch(path, opts);
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || res.statusText);
      return data;
    }

    async function loadStatus() {
      const s = await api("/api/status");
      const badges = document.getElementById("statusBadges");
      badges.innerHTML = [
        '<span class="badge ' + (s.hasGeminiApiKey ? 'ok' : 'warn') + '">Gemini Live: ' + (s.hasGeminiApiKey ? 'Configured' : 'Missing GEMINI_API_KEY') + '</span>',
        '<span class="badge ' + (s.spriteMode === 'live' ? 'ok' : 'warn') + '">Fly.io Sprites: ' + s.spriteMode + '</span>',
      ].join("");
    }

    async function loadTenants() {
      const data = await api("/api/tenants");
      tenants = data.tenants || [];
      const el = document.getElementById("tenantList");
      el.innerHTML = "";
      for (const t of tenants) {
        const div = document.createElement("div");
        div.className = "tenant-item" + (t.did === selectedDid ? " active" : "");
        div.innerHTML = "<strong>sip:" + t.did + "</strong> — " + t.companyName +
          '<div class="muted">Sprite: ' + t.spriteName + " | Transfer: " + t.transferUri + "</div>";
        div.onclick = () => selectTenant(t.did);
        el.appendChild(div);
      }
      if (tenants.length > 0 && !tenants.find((t) => t.did === selectedDid)) {
        selectedDid = tenants[0].did;
      }
      const cur = tenants.find((t) => t.did === selectedDid);
      if (cur) populateForm(cur);
    }

    function populateForm(t) {
      document.getElementById("fDid").value = t.did || "";
      document.getElementById("fCompany").value = t.companyName || "";
      document.getElementById("fSprite").value = t.spriteName || "";
      document.getElementById("fTransfer").value = t.transferUri || "";
      document.getElementById("fVoice").value = t.voice || "Aoede";
      document.getElementById("fPrompt").value = t.systemInstruction || "";
      document.getElementById("fGreeting").value = t.greeting || "";
      document.getElementById("activeCheckpointLabel").textContent =
        t.activeCheckpointId ? "Active checkpoint: " + t.activeCheckpointId : "No checkpoint yet";
    }

    function selectTenant(did) {
      selectedDid = did;
      loadTenants();
      loadCalls();
    }

    function newTenant() {
      populateForm({
        did: "sales",
        companyName: "New Customer Co",
        spriteName: "frontdesk-sales",
        transferUri: "sip:echo@127.0.0.1:5070",
        voice: "Aoede",
        systemInstruction: "You are the AI Front Desk for New Customer Co.",
        greeting: "Hello! Thanks for calling New Customer Co. How can I help?",
      });
    }

    async function saveTenant() {
      const did = document.getElementById("fDid").value.trim();
      if (!did) return alert("Enter a DID");
      await api("/api/tenants/" + encodeURIComponent(did), {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          companyName: document.getElementById("fCompany").value,
          spriteName: document.getElementById("fSprite").value,
          transferUri: document.getElementById("fTransfer").value,
          voice: document.getElementById("fVoice").value,
          systemInstruction: document.getElementById("fPrompt").value,
          greeting: document.getElementById("fGreeting").value,
        }),
      });
      selectedDid = did;
      await refreshAll();
    }

    async function spriteAction(action, body = {}) {
      const out = document.getElementById("spriteOutput");
      out.textContent = "Running " + action + " on " + selectedDid + "...";
      try {
        const res = await api("/api/tenants/" + encodeURIComponent(selectedDid) + "/sprite/" + action, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(body),
        });
        out.textContent = JSON.stringify(res, null, 2);
        await loadTenants();
      } catch (err) {
        out.textContent = "Error: " + err.message;
      }
    }

    function runDemoTool(tool, params) {
      spriteAction("exec", { tool, params });
    }

    async function loadCalls() {
      const data = await api("/api/calls?limit=20");
      const tbody = document.getElementById("callsBody");
      const calls = data.calls || [];
      if (calls.length === 0) {
        tbody.innerHTML = '<tr><td colspan="5" class="muted">No calls recorded yet. Dial sip:' + selectedDid + '@127.0.0.1:5060</td></tr>';
        return;
      }
      tbody.innerHTML = calls.map((c) => {
        const tools = (c.toolCalls || []).map((t) => t.tool || t.name).join(", ") || "—";
        const xfer = c.transferredTo ? " -> " + c.transferredTo : "";
        return "<tr><td><code>" + c.callId + "</code></td><td>" + c.did + "</td><td>" + c.status +
          "</td><td>" + c.durationSec + "s</td><td>" + tools + xfer + "</td></tr>";
      }).join("");
    }

    async function refreshAll() {
      await Promise.all([loadStatus(), loadTenants(), loadCalls()]);
    }

    refreshAll();
  </script>
</body>
</html>`;
}

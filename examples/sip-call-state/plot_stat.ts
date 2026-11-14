#!/usr/bin/env -S deno run --allow-read --allow-write --allow-net --allow-run

/**
 * plot_stat.ts - SIPp -trace_stat CSV Visualizer
 *
 * Visualizes SIPp performance test data from `-trace_stat` CSV files:
 * - High-contrast ASCII/Unicode terminal graphs for instant CLI visualization
 * - Standalone, interactive HTML dashboard with synchronized charts (Chart.js)
 * - Optional local web server (--serve) or automatic browser launch (--open)
 *
 * Usage:
 *   deno run -A plot_stat.ts <sipp_stat.csv> [options]
 *
 * Options:
 *   -o, --html <file>    Specify output HTML report path (default: <csv_name>.html)
 *   --terminal-only      Display terminal charts only (skip HTML generation)
 *   --open               Generate and open HTML report in default browser
 *   --serve [port]       Serve interactive dashboard on HTTP (default port: 8080)
 *   -h, --help           Show help
 */

interface StatRecord {
  index: number;
  elapsedSec: number;
  elapsedTime: string;
  currentTime: string;
  targetRate: number;
  callRateP: number;
  callRateC: number;
  currentCall: number;
  successfulP: number;
  successfulC: number;
  failedP: number;
  failedC: number;
  retransP: number;
  retransC: number;
  responseTimeMs: number;
  callLengthMs: number;
}

// Convert SIPp time format (HH:MM:SS:microseconds or HH:MM:SS) to milliseconds
function parseTimeToMs(s: string): number {
  if (!s) return 0;
  const parts = s.trim().split(":");
  if (parts.length === 4) {
    const hours = parseFloat(parts[0]) || 0;
    const mins = parseFloat(parts[1]) || 0;
    const secs = parseFloat(parts[2]) || 0;
    const usecs = parseFloat(parts[3]) || 0;
    return (hours * 3600 + mins * 60 + secs) * 1000 + usecs / 1000;
  }
  if (parts.length === 3) {
    const hours = parseFloat(parts[0]) || 0;
    const mins = parseFloat(parts[1]) || 0;
    const secs = parseFloat(parts[2]) || 0;
    return (hours * 3600 + mins * 60 + secs) * 1000;
  }
  const n = parseFloat(s);
  return isNaN(n) ? 0 : n;
}

function parseTimeToSec(s: string): number {
  return parseTimeToMs(s) / 1000;
}

function parseCsv(content: string): StatRecord[] {
  const lines = content.trim().split(/\r?\n/).filter((l) => l.trim().length > 0);
  if (lines.length < 2) {
    throw new Error("CSV file does not contain enough data (requires header + at least 1 row)");
  }

  // Detect delimiter (; is SIPp default, , if -stat_delimiter ',' was used)
  const headerLine = lines[0];
  const delimiter = headerLine.includes(";") ? ";" : ",";
  const headers = headerLine.split(delimiter).map((h) => h.trim());

  const getCol = (name: string): number => headers.indexOf(name);
  const targetRateIdx = getCol("TargetRate");
  const callRatePIdx = getCol("CallRate(P)");
  const callRateCIdx = getCol("CallRate(C)");
  const currentCallIdx = getCol("CurrentCall");
  const successPIdx = getCol("SuccessfulCall(P)");
  const successCIdx = getCol("SuccessfulCall(C)");
  const failedPIdx = getCol("FailedCall(P)");
  const failedCIdx = getCol("FailedCall(C)");
  const retransPIdx = getCol("Retransmissions(P)");
  const retransCIdx = getCol("Retransmissions(C)");
  const respTimePIdx = getCol("ResponseTime1(P)");
  const callLengthPIdx = getCol("CallLength(P)");
  const elapsedCIdx = getCol("ElapsedTime(C)");
  const currentTimeIdx = getCol("CurrentTime");

  const records: StatRecord[] = [];

  for (let i = 1; i < lines.length; i++) {
    const cols = lines[i].split(delimiter);
    if (cols.length < 10) continue;

    const val = (idx: number, fallback = 0): number => {
      if (idx < 0 || idx >= cols.length) return fallback;
      const v = parseFloat(cols[idx]);
      return isNaN(v) ? fallback : v;
    };

    const str = (idx: number, fallback = ""): string => {
      if (idx < 0 || idx >= cols.length) return fallback;
      return cols[idx].trim();
    };

    const elapsedStr = str(elapsedCIdx, `00:00:0${i}`);
    const elapsedSec = parseTimeToSec(elapsedStr) || i;

    records.push({
      index: i,
      elapsedSec,
      elapsedTime: elapsedStr,
      currentTime: str(currentTimeIdx),
      targetRate: val(targetRateIdx, 0),
      callRateP: val(callRatePIdx, 0),
      callRateC: val(callRateCIdx, 0),
      currentCall: val(currentCallIdx, 0),
      successfulP: val(successPIdx, 0),
      successfulC: val(successCIdx, 0),
      failedP: val(failedPIdx, 0),
      failedC: val(failedCIdx, 0),
      retransP: val(retransPIdx, 0),
      retransC: val(retransCIdx, 0),
      responseTimeMs: parseTimeToMs(str(respTimePIdx)),
      callLengthMs: parseTimeToMs(str(callLengthPIdx)),
    });
  }

  return records;
}

// ---------------------------------------------------------------------------
// Terminal ASCII / Unicode Chart Renderer
// ---------------------------------------------------------------------------

function renderTerminalChart(
  title: string,
  data: number[],
  unit: string,
  colorCode = "\x1b[36m",
  height = 8,
  width = 65,
): string {
  if (data.length === 0) return "";
  const min = Math.min(...data, 0);
  const max = Math.max(...data, 1);

  // Resample data to target console width
  const sampled: number[] = [];
  for (let i = 0; i < width; i++) {
    const idx = Math.min(Math.floor((i / width) * data.length), data.length - 1);
    sampled.push(data[idx]);
  }

  const BLOCKS = [" ", " ", "▂", "▃", "▄", "▅", "▆", "▇", "█"];
  const RESET = "\x1b[0m";
  const BOLD = "\x1b[1m";
  const DIM = "\x1b[2m";

  const lines: string[] = [];
  lines.push(
    `  ${BOLD}${title}${RESET} ${DIM}(Peak: ${max.toFixed(1)}${unit}, Avg: ${(
      data.reduce((a, b) => a + b, 0) / data.length
    ).toFixed(1)}${unit})${RESET}`,
  );

  for (let r = height - 1; r >= 0; r--) {
    const rowVal = min + ((max - min) * r) / (height - 1);
    const label = `${rowVal.toFixed(1).padStart(7)}${unit.padEnd(4)}`;
    let line = `  ${DIM}${label}┤${RESET} ${colorCode}`;

    for (let c = 0; c < width; c++) {
      const val = sampled[c];
      const norm = max === min ? 0 : (val - min) / (max - min);
      const charH = norm * height;

      if (charH >= r + 1) {
        line += "█";
      } else if (charH >= r) {
        const frac = charH - r;
        const bIdx = Math.min(Math.floor(frac * BLOCKS.length), BLOCKS.length - 1);
        line += BLOCKS[bIdx];
      } else {
        line += " ";
      }
    }
    line += RESET;
    lines.push(line);
  }
  lines.push(`  ${DIM}         └─${"─".repeat(width)}${RESET}`);
  return lines.join("\n");
}

function printTerminalReport(records: StatRecord[], sourceFile: string) {
  const BOLD = "\x1b[1m";
  const RESET = "\x1b[0m";
  const GREEN = "\x1b[32m";
  const RED = "\x1b[31m";
  const YELLOW = "\x1b[33m";
  const CYAN = "\x1b[36m";
  const MAGENTA = "\x1b[35m";
  const DIM = "\x1b[2m";

  const totalCalls = records.length > 0 ? records[records.length - 1].successfulC + records[records.length - 1].failedC : 0;
  const successfulCalls = records.length > 0 ? records[records.length - 1].successfulC : 0;
  const failedCalls = records.length > 0 ? records[records.length - 1].failedC : 0;
  const totalRetrans = records.length > 0 ? records[records.length - 1].retransC : 0;
  const peakCps = Math.max(...records.map((r) => r.callRateP), 0);
  const avgCps = records.length > 0
    ? records.reduce((s, r) => s + r.callRateP, 0) / records.length
    : 0;
  const peakActive = Math.max(...records.map((r) => r.currentCall), 0);
  const latencies = records.map((r) => r.responseTimeMs).filter((v) => v > 0);
  const avgLatency = latencies.length > 0 ? latencies.reduce((a, b) => a + b, 0) / latencies.length : 0;
  const maxLatency = latencies.length > 0 ? Math.max(...latencies) : 0;

  console.log("");
  console.log(`${BOLD}=========================================================================${RESET}`);
  console.log(`  ${BOLD}SIPp Performance Report:${RESET} ${CYAN}${sourceFile}${RESET}`);
  console.log(`${BOLD}=========================================================================${RESET}`);
  console.log("");

  // KPI Summary Card
  console.log(`  ${DIM}SUMMARY METRICS${RESET}`);
  console.log(`  ┌────────────────────────┬────────────────────────┬────────────────────────┐`);
  console.log(`  │ Total Calls:  ${BOLD}${String(totalCalls).padStart(8)}${RESET} │ Success Rate: ${GREEN}${((successfulCalls / (totalCalls || 1)) * 100).toFixed(1).padStart(7)}%${RESET} │ Failed Calls: ${failedCalls > 0 ? RED : GREEN}${String(failedCalls).padStart(8)}${RESET} │`);
  console.log(`  │ Peak CPS:     ${CYAN}${peakCps.toFixed(1).padStart(8)}${RESET} │ Avg CPS:      ${CYAN}${avgCps.toFixed(1).padStart(8)}${RESET} │ Peak Active:  ${YELLOW}${String(peakActive).padStart(8)}${RESET} │`);
  console.log(`  │ Retransmits:  ${totalRetrans > 0 ? YELLOW : GREEN}${String(totalRetrans).padStart(8)}${RESET} │ Avg RTT:      ${MAGENTA}${(avgLatency.toFixed(1) + "ms").padStart(8)}${RESET} │ Max RTT:      ${MAGENTA}${(maxLatency.toFixed(1) + "ms").padStart(8)}${RESET} │`);
  console.log(`  └────────────────────────┴────────────────────────┴────────────────────────┘`);
  console.log("");

  // Render Charts
  const cpsData = records.map((r) => r.callRateP);
  const activeData = records.map((r) => r.currentCall);
  const rttData = records.map((r) => r.responseTimeMs);
  const retransData = records.map((r) => r.retransP);

  console.log(renderTerminalChart("Call Rate Throughput (Calls / Second)", cpsData, "cps", GREEN, 8, 65));
  console.log("");
  console.log(renderTerminalChart("Concurrent Active Dialogs", activeData, "calls", YELLOW, 7, 65));
  console.log("");
  console.log(renderTerminalChart("Response Time (RTT Latency in ms)", rttData, "ms", MAGENTA, 7, 65));
  console.log("");
  if (totalRetrans > 0) {
    console.log(renderTerminalChart("UDP Retransmissions (Periodic)", retransData, "pkts", RED, 6, 65));
    console.log("");
  }
}

// ---------------------------------------------------------------------------
// Interactive HTML Dashboard Generator (Chart.js)
// ---------------------------------------------------------------------------

function escapeHtml(s: string): string {
  return s
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function generateHtmlDashboard(records: StatRecord[], sourceFile: string): string {
  const safeSourceFile = escapeHtml(sourceFile);
  const totalCalls = records.length > 0 ? records[records.length - 1].successfulC + records[records.length - 1].failedC : 0;
  const successfulCalls = records.length > 0 ? records[records.length - 1].successfulC : 0;
  const failedCalls = records.length > 0 ? records[records.length - 1].failedC : 0;
  const totalRetrans = records.length > 0 ? records[records.length - 1].retransC : 0;
  const peakCps = Math.max(...records.map((r) => r.callRateP), 0);
  const avgCps = records.length > 0
    ? records.reduce((s, r) => s + r.callRateP, 0) / records.length
    : 0;
  const peakActive = Math.max(...records.map((r) => r.currentCall), 0);
  const latencies = records.map((r) => r.responseTimeMs).filter((v) => v > 0);
  const avgLatency = latencies.length > 0 ? latencies.reduce((a, b) => a + b, 0) / latencies.length : 0;

  const labelsJson = JSON.stringify(records.map((r) => r.elapsedTime || `${r.elapsedSec}s`));
  const targetCpsJson = JSON.stringify(records.map((r) => r.targetRate));
  const measuredCpsJson = JSON.stringify(records.map((r) => r.callRateP));
  const cumulativeCpsJson = JSON.stringify(records.map((r) => r.callRateC));
  const activeCallsJson = JSON.stringify(records.map((r) => r.currentCall));
  const rttJson = JSON.stringify(records.map((r) => r.responseTimeMs));
  const callLengthJson = JSON.stringify(records.map((r) => r.callLengthMs));
  const successJson = JSON.stringify(records.map((r) => r.successfulP));
  const failedJson = JSON.stringify(records.map((r) => r.failedP));
  const retransJson = JSON.stringify(records.map((r) => r.retransP));

  return `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>SIPp Performance Report - ${safeSourceFile}</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.1/dist/chart.umd.min.js"></script>
  <style>
    :root {
      --bg: #0f172a;
      --card-bg: #1e293b;
      --border: #334155;
      --text: #f8fafc;
      --text-dim: #94a3b8;
      --green: #10b981;
      --cyan: #06b6d4;
      --blue: #3b82f6;
      --yellow: #f59e0b;
      --red: #ef4444;
      --purple: #a855f7;
    }
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
      background-color: var(--bg);
      color: var(--text);
      padding: 24px;
      line-height: 1.5;
    }
    .header {
      margin-bottom: 24px;
      display: flex;
      justify-content: space-between;
      align-items: center;
      flex-wrap: wrap;
      gap: 12px;
      border-bottom: 1px solid var(--border);
      padding-bottom: 16px;
    }
    .header h1 { font-size: 1.6rem; font-weight: 700; display: flex; align-items: center; gap: 8px; }
    .badge {
      font-size: 0.85rem;
      background: var(--border);
      color: var(--cyan);
      padding: 4px 10px;
      border-radius: 6px;
      font-family: monospace;
    }
    .grid-kpis {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
      gap: 16px;
      margin-bottom: 24px;
    }
    .card {
      background: var(--card-bg);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 16px;
    }
    .card-title {
      font-size: 0.8rem;
      text-transform: uppercase;
      letter-spacing: 0.05em;
      color: var(--text-dim);
      margin-bottom: 6px;
    }
    .card-val {
      font-size: 1.8rem;
      font-weight: 700;
    }
    .val-green { color: var(--green); }
    .val-cyan { color: var(--cyan); }
    .val-yellow { color: var(--yellow); }
    .val-red { color: var(--red); }
    .val-purple { color: var(--purple); }

    .chart-container {
      background: var(--card-bg);
      border: 1px solid var(--border);
      border-radius: 10px;
      padding: 20px;
      margin-bottom: 24px;
    }
    .chart-title {
      font-size: 1.1rem;
      font-weight: 600;
      margin-bottom: 14px;
      display: flex;
      justify-content: space-between;
      align-items: center;
    }
    canvas { width: 100% !important; max-height: 320px; }
    .grid-charts {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(500px, 1fr));
      gap: 24px;
    }
    @media (max-width: 768px) {
      .grid-charts { grid-template-columns: 1fr; }
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 0.85rem;
      margin-top: 10px;
    }
    th, td {
      padding: 8px 12px;
      text-align: left;
      border-bottom: 1px solid var(--border);
    }
    th { color: var(--text-dim); font-weight: 600; background: rgba(0,0,0,0.2); }
    tr:hover { background: rgba(255,255,255,0.03); }
    .table-container {
      max-height: 360px;
      overflow-y: auto;
    }
  </style>
</head>
<body>

  <div class="header">
    <div>
      <h1>⚡ SIPp Performance Report</h1>
      <p style="color: var(--text-dim); font-size: 0.9rem; margin-top: 4px;">Data source: <code>${safeSourceFile}</code></p>
    </div>
    <span class="badge">${records.length} Sample Points</span>
  </div>

  <!-- KPI Badges -->
  <div class="grid-kpis">
    <div class="card">
      <div class="card-title">Total Calls</div>
      <div class="card-val">${totalCalls.toLocaleString()}</div>
    </div>
    <div class="card">
      <div class="card-title">Success Rate</div>
      <div class="card-val val-green">${((successfulCalls / (totalCalls || 1)) * 100).toFixed(1)}%</div>
    </div>
    <div class="card">
      <div class="card-title">Peak CPS</div>
      <div class="card-val val-cyan">${peakCps.toFixed(1)}</div>
    </div>
    <div class="card">
      <div class="card-title">Avg CPS</div>
      <div class="card-val val-cyan">${avgCps.toFixed(1)}</div>
    </div>
    <div class="card">
      <div class="card-title">Peak Active Calls</div>
      <div class="card-val val-yellow">${peakActive}</div>
    </div>
    <div class="card">
      <div class="card-title">Avg Latency (RTT)</div>
      <div class="card-val val-purple">${avgLatency.toFixed(1)} ms</div>
    </div>
    <div class="card">
      <div class="card-title">Retransmissions</div>
      <div class="card-val ${totalRetrans > 0 ? "val-yellow" : "val-green"}">${totalRetrans}</div>
    </div>
  </div>

  <!-- Charts -->
  <div class="grid-charts">
    <div class="chart-container">
      <div class="chart-title">Call Rate Throughput (CPS)</div>
      <canvas id="cpsChart"></canvas>
    </div>

    <div class="chart-container">
      <div class="chart-title">Active Concurrent Dialogs</div>
      <canvas id="activeChart"></canvas>
    </div>

    <div class="chart-container">
      <div class="chart-title">Response Time & Duration (ms)</div>
      <canvas id="latencyChart"></canvas>
    </div>

    <div class="chart-container">
      <div class="chart-title">Call Outcomes & Retransmissions</div>
      <canvas id="outcomesChart"></canvas>
    </div>
  </div>

  <!-- Detailed Data Table -->
  <div class="chart-container">
    <div class="chart-title">Time Series Snapshot Data</div>
    <div class="table-container">
      <table>
        <thead>
          <tr>
            <th>Time</th>
            <th>Target CPS</th>
            <th>Periodic CPS</th>
            <th>Cumulative CPS</th>
            <th>Active Calls</th>
            <th>Success (P)</th>
            <th>Failed (P)</th>
            <th>Retrans (P)</th>
            <th>RTT (ms)</th>
          </tr>
        </thead>
        <tbody>
          ${records.map((r) => `
            <tr>
              <td><code>${escapeHtml(r.elapsedTime)}</code></td>
              <td>${r.targetRate.toFixed(1)}</td>
              <td><strong>${r.callRateP.toFixed(1)}</strong></td>
              <td>${r.callRateC.toFixed(1)}</td>
              <td>${r.currentCall}</td>
              <td style="color:var(--green)">${r.successfulP}</td>
              <td style="color:${r.failedP > 0 ? "var(--red)" : "inherit"}">${r.failedP}</td>
              <td style="color:${r.retransP > 0 ? "var(--yellow)" : "inherit"}">${r.retransP}</td>
              <td>${r.responseTimeMs.toFixed(1)} ms</td>
            </tr>
          `).join("")}
        </tbody>
      </table>
    </div>
  </div>

  <script>
    const labels = ${labelsJson};
    const commonGrid = { color: 'rgba(255,255,255,0.06)' };

    // 1. CPS Chart
    new Chart(document.getElementById('cpsChart'), {
      type: 'line',
      data: {
        labels: labels,
        datasets: [
          {
            label: 'Measured CPS (Periodic)',
            data: ${measuredCpsJson},
            borderColor: '#10b981',
            backgroundColor: 'rgba(16, 185, 129, 0.1)',
            fill: true,
            tension: 0.3,
            borderWidth: 2
          },
          {
            label: 'Target CPS',
            data: ${targetCpsJson},
            borderColor: '#64748b',
            borderDash: [5, 5],
            borderWidth: 1.5,
            fill: false,
            tension: 0
          },
          {
            label: 'Cumulative CPS',
            data: ${cumulativeCpsJson},
            borderColor: '#06b6d4',
            borderWidth: 1.5,
            fill: false,
            tension: 0.3
          }
        ]
      },
      options: {
        responsive: true,
        plugins: { legend: { labels: { color: '#cbd5e1' } } },
        scales: {
          x: { grid: commonGrid, ticks: { color: '#94a3b8' } },
          y: { grid: commonGrid, ticks: { color: '#94a3b8' }, title: { display: true, text: 'Calls / Sec', color: '#94a3b8' } }
        }
      }
    });

    // 2. Active Calls Chart
    new Chart(document.getElementById('activeChart'), {
      type: 'line',
      data: {
        labels: labels,
        datasets: [
          {
            label: 'Active Calls (In-flight)',
            data: ${activeCallsJson},
            borderColor: '#f59e0b',
            backgroundColor: 'rgba(245, 158, 11, 0.15)',
            fill: true,
            tension: 0.3,
            borderWidth: 2
          }
        ]
      },
      options: {
        responsive: true,
        plugins: { legend: { labels: { color: '#cbd5e1' } } },
        scales: {
          x: { grid: commonGrid, ticks: { color: '#94a3b8' } },
          y: { grid: commonGrid, ticks: { color: '#94a3b8' }, title: { display: true, text: 'Concurrent Calls', color: '#94a3b8' } }
        }
      }
    });

    // 3. Response Time & Call Duration
    new Chart(document.getElementById('latencyChart'), {
      type: 'line',
      data: {
        labels: labels,
        datasets: [
          {
            label: 'Response Time (RTT ms)',
            data: ${rttJson},
            borderColor: '#a855f7',
            backgroundColor: 'rgba(168, 85, 247, 0.1)',
            fill: true,
            tension: 0.3,
            borderWidth: 2
          },
          {
            label: 'Call Length (ms)',
            data: ${callLengthJson},
            borderColor: '#3b82f6',
            borderWidth: 1.5,
            fill: false,
            tension: 0.3
          }
        ]
      },
      options: {
        responsive: true,
        plugins: { legend: { labels: { color: '#cbd5e1' } } },
        scales: {
          x: { grid: commonGrid, ticks: { color: '#94a3b8' } },
          y: { grid: commonGrid, ticks: { color: '#94a3b8' }, title: { display: true, text: 'Milliseconds (ms)', color: '#94a3b8' } }
        }
      }
    });

    // 4. Outcomes & Retransmissions
    new Chart(document.getElementById('outcomesChart'), {
      type: 'bar',
      data: {
        labels: labels,
        datasets: [
          {
            label: 'Successful Calls (P)',
            data: ${successJson},
            backgroundColor: '#10b981'
          },
          {
            label: 'Failed Calls (P)',
            data: ${failedJson},
            backgroundColor: '#ef4444'
          },
          {
            label: 'UDP Retransmissions (P)',
            data: ${retransJson},
            backgroundColor: '#f59e0b'
          }
        ]
      },
      options: {
        responsive: true,
        plugins: { legend: { labels: { color: '#cbd5e1' } } },
        scales: {
          x: { grid: commonGrid, ticks: { color: '#94a3b8' } },
          y: { grid: commonGrid, ticks: { color: '#94a3b8' }, title: { display: true, text: 'Count per Interval', color: '#94a3b8' } }
        }
      }
    });
  </script>
</body>
</html>`;
}

// ---------------------------------------------------------------------------
// Main CLI Runner
// ---------------------------------------------------------------------------

async function main() {
  const args = Deno.args;

  if (args.length === 0 || args.includes("-h") || args.includes("--help")) {
    console.log(`
SIPp -trace_stat CSV Visualizer

Usage:
  deno run -A plot_stat.ts <sipp_stat.csv> [options]

Options:
  -o, --html <file>    Specify custom output HTML report path
  --terminal-only      Only print ASCII charts to terminal (do not write HTML)
  --open               Generate and open HTML report in default browser
  --serve [port]       Serve interactive dashboard on a local HTTP port (default: 8080)
  -h, --help           Show this help message

Examples:
  deno run -A plot_stat.ts test_stat.csv
  deno run -A plot_stat.ts test_stat.csv --open
  deno run -A plot_stat.ts test_stat.csv --serve 8080
`);
    Deno.exit(0);
  }

  // Parse arguments
  let csvPath = "";
  let htmlPath = "";
  let terminalOnly = false;
  let openBrowser = false;
  let servePort: number | null = null;

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    if (arg === "-o" || arg === "--html") {
      htmlPath = args[++i];
    } else if (arg === "--terminal-only") {
      terminalOnly = true;
    } else if (arg === "--open") {
      openBrowser = true;
    } else if (arg === "--serve") {
      const nextArg = args[i + 1];
      if (nextArg && !nextArg.startsWith("-") && !isNaN(parseInt(nextArg))) {
        servePort = parseInt(nextArg);
        i++;
      } else {
        servePort = 8080;
      }
    } else if (!arg.startsWith("-") && !csvPath) {
      csvPath = arg;
    }
  }

  if (!csvPath) {
    console.error("Error: Please provide a SIPp -trace_stat CSV file.");
    Deno.exit(1);
  }

  // Read and parse CSV
  let content = "";
  try {
    content = await Deno.readTextFile(csvPath);
  } catch (err) {
    console.error(`Error reading '${csvPath}':`, err instanceof Error ? err.message : err);
    Deno.exit(1);
  }

  const records = parseCsv(content);

  // 1. Render Terminal Visualizer
  printTerminalReport(records, csvPath);

  // 2. Generate HTML Report unless --terminal-only
  if (!terminalOnly || servePort !== null || openBrowser) {
    if (!htmlPath) {
      htmlPath = csvPath.replace(/\.csv$/i, "") + "_report.html";
      if (htmlPath === csvPath) htmlPath = csvPath + ".html";
    }

    const htmlContent = generateHtmlDashboard(records, csvPath);
    await Deno.writeTextFile(htmlPath, htmlContent);
    console.log(`\x1b[32m✔ Interactive HTML report generated:\x1b[0m ${htmlPath}`);

    // If --open, launch in browser
    if (openBrowser) {
      console.log(`Opening ${htmlPath} in browser...`);
      const cmd = Deno.build.os === "darwin" ? "open" : Deno.build.os === "windows" ? "cmd" : "xdg-open";
      const cmdArgs = Deno.build.os === "windows" ? ["/c", "start", "", htmlPath] : [htmlPath];
      try {
        const p = new Deno.Command(cmd, { args: cmdArgs });
        await p.spawn();
      } catch (_e) {
        console.log(`(Could not auto-launch browser with ${cmd}. Please open ${htmlPath} manually.)`);
      }
    }

    // If --serve, start local HTTP server
    if (servePort !== null) {
      console.log(`\n\x1b[1m🚀 Serving dashboard at:\x1b[0m \x1b[36mhttp://127.0.0.1:${servePort}/\x1b[0m (Press Ctrl+C to stop)`);
      Deno.serve({ hostname: "127.0.0.1", port: servePort }, () => {
        return new Response(htmlContent, {
          headers: { "content-type": "text/html; charset=utf-8" },
        });
      });
    }
  }
}

if (import.meta.main) {
  main();
}

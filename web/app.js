import { Engine, supported, maxThreads } from "./engine.js";
import { SAMPLE_NAME, SAMPLE_ROWS } from "./sample.js";

const $ = (id) => document.getElementById(id);
const PREVIEW_ROWS = 1000;
const fmt = new Intl.NumberFormat("en-US");

const engine = new Engine();
/** name → { kind: "file", blob } | { kind: "sample" }: enough to load it again after a restart. */
const sources = new Map();
let busy = false, lastResult = null, started = false;

// ---------- small helpers ----------

const size = (n) => n < 1024 ? `${n} B` : n < 1048576 ? `${(n / 1024).toFixed(1)} KB` : n < 1073741824 ? `${(n / 1048576).toFixed(1)} MB` : `${(n / 1073741824).toFixed(2)} GB`;
const time = (ms) => ms < 10 ? `${ms.toFixed(2)} ms` : ms < 1000 ? `${ms.toFixed(1)} ms` : `${(ms / 1000).toFixed(2)} s`;
const el = (tag, props = {}, ...kids) => { const e = Object.assign(document.createElement(tag), props); e.append(...kids); return e; };

/** A name the SQL can hold between single quotes. */
function tableName(name) {
  let n = name.replace(/['"\\\/\x00-\x1f]/g, "_");
  if (new TextEncoder().encode(n).length > 200) n = n.slice(-100);
  return n || "data.csv";
}

/** The first `limit` records of CSV text: [header, ...rows]. */
function parseCsv(text, limit) {
  const rows = []; let row = [], field = "", i = 0, quoted = false;
  const n = text.length;
  while (i < n && rows.length <= limit) {
    const c = text[i];
    if (quoted) {
      if (c === '"') { if (text[i + 1] === '"') { field += '"'; i += 2; continue; } quoted = false; i++; continue; }
      field += c; i++; continue;
    }
    if (c === '"') { quoted = true; i++; continue; }
    if (c === ",") { row.push(field); field = ""; i++; continue; }
    if (c === "\n" || c === "\r") {
      if (c === "\r" && text[i + 1] === "\n") i++;
      row.push(field); rows.push(row); row = []; field = ""; i++; continue;
    }
    field += c; i++;
  }
  if ((field !== "" || row.length) && rows.length <= limit) { row.push(field); rows.push(row); }
  return rows;
}

/** The query as one shell command. */
function cliCommand(sql) {
  const one = sql.trim().replace(/\s*\n\s*/g, " ");
  return `csvql "${one.replace(/[\\"$`]/g, "\\$&")}"`;
}

// ---------- engine lifecycle ----------

function status(text) { $("engine-status").textContent = text; }

async function start() {
  status("Starting the engine…");
  await engine.start();
  started = true;
  status(`Engine ready: ${maxThreads} threads, up to ${size(engine.memoryLimit)} of memory.`);
  setBusy(busy);
}

/** After a cancel or a crash: a new engine, with the same files. */
async function restart(why) {
  started = false;
  setBusy(true);
  engine.stop();
  $("load-status").textContent = why;
  await start();
  await engine.setThreads(Number($("threads").value));
  for (const [name, src] of sources) {
    try {
      if (src.kind === "sample") await engine.sample(name, SAMPLE_ROWS);
      else await engine.load(name, src.blob);
    } catch (e) { sources.delete(name); showError(`${name}: ${e.message}`); }
  }
  $("load-status").textContent = sources.size ? "Engine restarted, files loaded again." : "Engine restarted.";
  renderFiles();
  setBusy(false);
}

engine.onProgress = ({ done, total }) => { $("load-status").textContent = `Reading… ${size(done)} of ${size(total)}`; };
engine.onCrash = (message) => {
  showError(`The engine stopped: ${message}\nIt has been restarted.`);
  restart("Restarting the engine…").catch((e) => { showError(e.message); setBusy(false); });
};

// ---------- data ----------

const headers = new Map(); // name → column names

function renderFiles() {
  const list = $("files");
  list.replaceChildren();
  for (const [name, src] of sources) {
    const cols = headers.get(name) || [];
    const head = el("div", { className: "head" },
      el("span", { className: "fname", textContent: name }),
      el("span", { className: "muted small", textContent: `${size(src.bytes)}${src.rows ? ` · ${fmt.format(src.rows)} rows` : ""} · ${cols.length} columns` }),
      el("span", { className: "grow" }));
    if (src.kind === "sample") head.append(el("button", { className: "link", type: "button", textContent: "Download it", title: "Save the sample to run the same query with the csvql binary", onclick: () => downloadFile(name) }));
    head.append(el("button", { className: "link", type: "button", textContent: "Remove", onclick: () => removeFile(name) }));
    const chips = el("div", { className: "chips" });
    for (const c of cols.slice(0, 40)) chips.append(el("button", { className: "chip col", type: "button", textContent: c, title: "Insert into the query", onclick: () => insert(c) }));
    if (cols.length > 40) chips.append(el("span", { className: "muted small", textContent: `+${cols.length - 40} more` }));
    list.append(el("li", {}, head, chips));
  }
  renderExamples();
}

function insert(text) {
  const t = $("sql");
  const needsQuote = !/^[A-Za-z_][A-Za-z0-9_]*$/.test(text);
  t.setRangeText(needsQuote ? `"${text.replace(/"/g, '""')}"` : text, t.selectionStart, t.selectionEnd, "end");
  t.focus();
}

function examplesFor(name) {
  if (sources.get(name)?.kind === "sample") return [
    ["First rows", `SELECT * FROM '${name}' LIMIT 100`],
    ["Count", `SELECT COUNT(*) FROM '${name}'`],
    ["Revenue by country", `SELECT country, COUNT(*) AS orders, SUM(amount) AS revenue\nFROM '${name}'\nGROUP BY country\nORDER BY revenue DESC`],
    ["Top orders", `SELECT order_id, customer_id, amount\nFROM '${name}'\nWHERE category = 'books' AND amount > 900\nORDER BY amount DESC\nLIMIT 50`],
    ["Best customers", `SELECT customer_id, COUNT(*) AS orders, SUM(amount) AS spent\nFROM '${name}'\nGROUP BY customer_id\nORDER BY spent DESC\nLIMIT 20`],
    ["Sort everything", `SELECT * FROM '${name}' ORDER BY amount DESC`],
  ];
  const cols = headers.get(name) || [];
  const q = (c) => /^[A-Za-z_][A-Za-z0-9_]*$/.test(c) ? c : `"${c.replace(/"/g, '""')}"`;
  const out = [["First rows", `SELECT * FROM '${name}' LIMIT 100`], ["Count", `SELECT COUNT(*) FROM '${name}'`]];
  if (cols.length) out.push([`Group by ${cols[0]}`, `SELECT ${q(cols[0])}, COUNT(*) AS n\nFROM '${name}'\nGROUP BY ${q(cols[0])}\nORDER BY n DESC\nLIMIT 20`]);
  return out;
}

function renderExamples() {
  const box = $("examples");
  box.replaceChildren();
  const name = [...sources.keys()].pop();
  if (!name) return;
  for (const [label, sql] of examplesFor(name)) {
    box.append(el("button", { className: "chip", type: "button", textContent: label, onclick: () => { $("sql").value = sql; run(); } }));
  }
}

async function added(name, info, src) {
  sources.set(name, { ...src, bytes: info.bytes, rows: info.rows });
  headers.set(name, parseCsv(info.header, 1)[0] || []);
  renderFiles();
  $("sql").value = `SELECT * FROM '${name}' LIMIT 100`;
  await run();
}

async function loadFiles(files) {
  if (!started || busy) return;
  for (const file of files) {
    const name = tableName(file.name);
    $("load-status").textContent = `Reading ${name}…`;
    setBusy(true);
    try {
      const t0 = performance.now();
      const info = await engine.load(name, file);
      $("load-status").textContent = `${name}: ${size(info.bytes)} read into this tab in ${time(performance.now() - t0)}. Nothing was uploaded.`;
      setBusy(false);
      await added(name, info, { kind: "file", blob: file });
    } catch (e) {
      setBusy(false);
      $("load-status").textContent = "";
      if (e.message !== "stopped") showError(`${name}: ${e.message}`);
    }
  }
}

async function loadSample() {
  if (!started || busy) return;
  setBusy(true);
  $("load-status").textContent = `Generating ${fmt.format(SAMPLE_ROWS)} rows…`;
  try {
    const info = await engine.sample(SAMPLE_NAME, SAMPLE_ROWS);
    $("load-status").textContent = `${SAMPLE_NAME}: ${fmt.format(info.rows)} rows (${size(info.bytes)}) generated on this device in ${time(info.ms)}.`;
    setBusy(false);
    await added(SAMPLE_NAME, info, { kind: "sample" });
  } catch (e) {
    setBusy(false);
    if (e.message !== "stopped") showError(e.message);
  }
}

async function removeFile(name) {
  if (busy) return;
  await engine.remove(name);
  sources.delete(name); headers.delete(name);
  renderFiles();
}

function save(bytes, name) {
  const url = URL.createObjectURL(new Blob([bytes], { type: "text/csv" }));
  const a = el("a", { href: url, download: name });
  document.body.append(a); a.click(); a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 10_000);
}

async function downloadFile(name) {
  if (busy) return;
  save(await engine.read(name), name);
}

// ---------- query ----------

function setBusy(on) {
  busy = on;
  $("run").disabled = on || !started;
  $("sample").disabled = on;
  $("cancel").hidden = true;
}

function showError(text) {
  const e = $("error");
  e.textContent = text; e.hidden = false;
}

function renderTable(rows) {
  const table = $("table");
  table.replaceChildren();
  if (!rows.length) { $("table-wrap").hidden = true; return; }
  const [header, ...body] = rows;
  const numeric = header.map((_, c) => body.length > 0 && body.slice(0, 50).every((r) => r[c] === undefined || r[c] === "" || /^-?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/i.test(r[c])));
  const thead = el("thead", {}, el("tr", {}, ...header.map((h, c) => el("th", { textContent: h, className: numeric[c] ? "num" : "" }))));
  const tbody = el("tbody");
  for (const r of body) tbody.append(el("tr", {}, ...header.map((_, c) => el("td", { textContent: r[c] ?? "", className: numeric[c] ? "num" : "" }))));
  table.append(thead, tbody);
  $("table-wrap").hidden = false;
  $("table-wrap").scrollTop = 0;
}

async function run() {
  const sql = $("sql").value.trim();
  if (!sql || busy || !started) return;
  setBusy(true);
  $("error").hidden = true;
  const showCancel = setTimeout(() => { $("cancel").hidden = false; }, 400);
  $("cli").textContent = cliCommand(sql);
  const files = [...sources.keys()].filter((n) => sql.includes(`'${n}'`));
  $("cli-note").textContent = files.length ? `Run it in the folder that holds ${files.join(" and ")}.` : "";
  const threads = engine.threads;
  let r;
  try {
    r = await engine.run(sql);
  } catch (e) {
    clearTimeout(showCancel);
    if (e.message !== "stopped") { setBusy(false); showError(e.message); }
    return;
  }
  clearTimeout(showCancel);
  setBusy(false);
  const stats = $("stats");
  if (!r.ok) {
    lastResult = null;
    stats.replaceChildren(el("span", { className: "muted", textContent: "The query did not run." }));
    showError(`error: ${r.error}`);
    $("table-wrap").hidden = true; $("truncated").hidden = true; $("download").hidden = true;
    return;
  }
  lastResult = r.result;
  const fact = (value, label) => el("span", { className: "fact" }, el("b", { textContent: value }), ` ${label}`);
  stats.replaceChildren(
    el("span", { className: "time", textContent: time(r.ms) }),
    fact(fmt.format(r.rows), r.rows === 1 ? "row" : "rows"),
    fact(size(r.result.length), "of output"),
    fact(String(threads), threads === 1 ? "thread" : "threads"));
  // Only the head of a large result is decoded and shown.
  const head = r.result.subarray(0, Math.min(r.result.length, 4 << 20));
  renderTable(parseCsv(new TextDecoder().decode(head), PREVIEW_ROWS));
  const shown = Math.max(0, $("table").tBodies[0]?.rows.length ?? 0);
  $("truncated").hidden = shown >= r.rows;
  $("truncated").textContent = `Showing the first ${fmt.format(shown)} of ${fmt.format(r.rows)} rows. Download the CSV for all of them.`;
  $("download").hidden = r.result.length === 0;
}

async function cancel() {
  $("cancel").hidden = true;
  $("stats").replaceChildren(el("span", { className: "muted", textContent: "Cancelled." }));
  try { await restart("Cancelling: restarting the engine…"); } catch (e) { showError(e.message); setBusy(false); }
}

// ---------- wiring ----------

function wire() {
  const mac = /Mac|iPhone|iPad/.test(navigator.platform);
  $("run-key").textContent = mac ? "⌘ ↵" : "Ctrl ↵";
  $("run").onclick = run;
  $("cancel").onclick = cancel;
  $("sample").onclick = loadSample;
  $("sql").addEventListener("keydown", (e) => { if (e.key === "Enter" && (e.metaKey || e.ctrlKey)) { e.preventDefault(); run(); } });
  $("file").onchange = (e) => { loadFiles([...e.target.files]); e.target.value = ""; };
  $("drop").addEventListener("keydown", (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); $("file").click(); } });
  $("download").onclick = () => { if (lastResult) save(lastResult, "result.csv"); };
  $("copy").onclick = async () => {
    await navigator.clipboard.writeText($("cli").textContent);
    $("copy").textContent = "Copied"; setTimeout(() => { $("copy").textContent = "Copy"; }, 1200);
  };

  const sel = $("threads");
  for (let n = 1; n <= maxThreads; n = n * 2 > maxThreads && n !== maxThreads ? maxThreads : n * 2) sel.append(el("option", { value: n, textContent: n }));
  sel.value = maxThreads;
  sel.onchange = () => engine.setThreads(Number(sel.value));

  // The whole page takes a drop.
  let depth = 0;
  const hasFiles = (e) => [...(e.dataTransfer?.types || [])].includes("Files");
  addEventListener("dragenter", (e) => { if (hasFiles(e)) { e.preventDefault(); depth++; $("overlay").hidden = false; } });
  addEventListener("dragover", (e) => { if (hasFiles(e)) e.preventDefault(); });
  addEventListener("dragleave", () => { if (--depth <= 0) { depth = 0; $("overlay").hidden = true; } });
  addEventListener("drop", (e) => {
    if (!hasFiles(e)) return;
    e.preventDefault(); depth = 0; $("overlay").hidden = true;
    loadFiles([...e.dataTransfer.files]);
  });
}

wire();
if (!supported()) {
  const n = $("unsupported");
  n.hidden = false;
  n.textContent = "This browser does not give this page shared memory (SharedArrayBuffer), which the engine's threads need. A current Chrome, Edge, Firefox or Safari does. In the meantime: brew install melihbirim/csvql/csvql";
  status("");
} else {
  start().catch((e) => { showError(`The engine could not start: ${e.message}`); status(""); });
}

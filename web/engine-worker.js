// The engine's own thread. A query blocks until it is done, which a page's
// main thread may not do, so the page talks to this worker instead.
import { makeImports, listFiles, addFile, removeFile, sweepScratch } from "./wasi.js";
import { generateSample } from "./sample.js";

let shared, exports, threads = 1;
let out = [], err = [];

const mem = () => new Uint8Array(shared.memory.buffer);
const PAD = 64; // zeroes after a file: a vector read past its end stays inside it

function drop(name) {
  const f = listFiles(shared.ftab).find((x) => x.name === name && !x.scratch);
  if (!f) return;
  removeFile(shared.ftab, f.index);
  exports.csvql_free(f.ptr, f.len + PAD);
}

function reserve(name, len) {
  drop(name);
  const ptr = exports.csvql_alloc(len + PAD) >>> 0;
  if (!ptr) throw new Error(`Not enough memory for ${name} (${(len / 1048576).toFixed(0)} MB). A browser tab can hold about 4 GB in all.`);
  mem().fill(0, ptr + len, ptr + len + PAD);
  return ptr;
}

function register(name, ptr, len) {
  if (addFile(shared.ftab, name, ptr, len) < 0) {
    exports.csvql_free(ptr, len + PAD);
    throw new Error("Too many files are loaded. Remove one first.");
  }
}

/** The first line of a file, for the column list. */
function headerOf(ptr, len) {
  const head = mem().slice(ptr, ptr + Math.min(len, 65536));
  let end = head.indexOf(10);
  if (end < 0) end = head.length;
  return new TextDecoder().decode(head.subarray(0, end)).replace(/\r$/, "");
}

async function load(name, blob, id) {
  const len = blob.size;
  if (len > 0xfff00000) throw new Error(`${name} is larger than a browser tab's memory (4 GB).`);
  const ptr = reserve(name, len);
  let at = 0, last = 0;
  try {
    const reader = blob.stream().getReader();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      mem().set(value, ptr + at);
      at += value.length;
      if (at - last > 32 << 20) { last = at; self.postMessage({ type: "progress", id, done: at, total: len }); }
    }
  } catch (e) {
    exports.csvql_free(ptr, len + PAD);
    throw e;
  }
  register(name, ptr, len);
  return { bytes: len, header: headerOf(ptr, len) };
}

function sample(name, rows) {
  const t0 = performance.now();
  const bytes = generateSample(rows);
  const ptr = reserve(name, bytes.length);
  mem().set(bytes, ptr);
  register(name, ptr, bytes.length);
  return { bytes: bytes.length, header: headerOf(ptr, bytes.length), ms: performance.now() - t0, rows };
}

/** Records in CSV output, the header not counted. A newline inside quotes is not a record's end. */
function countRows(b) {
  let n = 0, quoted = false;
  for (let i = 0; i < b.length; i++) {
    const c = b[i];
    if (c === 34) quoted = !quoted;
    else if (c === 10 && !quoted) n++;
  }
  if (b.length && b[b.length - 1] !== 10) n++;
  return Math.max(0, n - 1);
}

function run(sql) {
  const q = new TextEncoder().encode(sql);
  const p = exports.csvql_alloc(q.length || 1) >>> 0;
  if (!p) throw new Error("Out of memory.");
  mem().set(q, p);
  out = []; err = [];
  const t0 = performance.now();
  const rc = exports.csvql_run(p, q.length, threads, 0);
  const ms = performance.now() - t0;
  exports.csvql_free(p, q.length || 1);
  sweepScratch(shared.ftab, exports.csvql_free); // what the engine staged for this query

  let size = 0;
  for (const c of out) size += c.length;
  const result = new Uint8Array(size);
  let at = 0;
  for (const c of out) { result.set(c, at); at += c.length; }
  out = [];
  const dec = new TextDecoder();
  const error = rc === 0 ? null : (err.map((c) => dec.decode(c)).join("") || "query failed");
  return { ok: rc === 0, ms, error, rows: rc === 0 ? countRows(result) : 0, result };
}

self.onmessage = async ({ data }) => {
  const { id, type } = data;
  try {
    let value, transfer = [];
    if (type === "init") {
      shared = data.shared; threads = data.threads;
      const instance = new WebAssembly.Instance(data.module, makeImports(shared, {
        stdout: (b) => out.push(b),
        stderr: (b) => err.push(b),
        exports: () => exports,
      }));
      exports = instance.exports;
      exports._initialize();
    } else if (type === "threads") {
      threads = data.threads;
    } else if (type === "load") {
      value = await load(data.name, data.blob, id);
    } else if (type === "sample") {
      value = sample(data.name, data.rows);
    } else if (type === "remove") {
      drop(data.name);
    } else if (type === "read") {
      const f = listFiles(shared.ftab).find((x) => x.name === data.name);
      if (!f) throw new Error("No such file.");
      value = mem().slice(f.ptr, f.ptr + f.len);
      transfer = [value.buffer];
    } else if (type === "run") {
      value = run(data.sql);
      transfer = [value.result.buffer];
    }
    self.postMessage({ type: "done", id, value }, transfer);
  } catch (e) {
    // A trap (RuntimeError) leaves the module in an unknown state.
    const fatal = e instanceof WebAssembly.RuntimeError;
    self.postMessage({ type: "done", id, error: e && e.message ? e.message : String(e), fatal });
  }
};

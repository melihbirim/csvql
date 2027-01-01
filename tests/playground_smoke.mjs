// Starts the built playground engine, with its real workers, and runs queries.
// A build that links can still fail here: the engine may ask for a WASI call
// that web/wasi.js does not have.
//
//   zig build wasm -Doptimize=ReleaseFast && node tests/playground_smoke.mjs
import assert from "node:assert/strict";
import { readFile } from "node:fs/promises";
import { Worker as NodeWorker } from "node:worker_threads";

const dir = new URL("../zig-out/playground/", import.meta.url);

// What the page's files use of a browser, on Node's own workers.
const inWorker = `
  const { parentPort, workerData } = require("node:worker_threads");
  globalThis.self = globalThis;
  self.postMessage = (m, transfer) => parentPort.postMessage(m, transfer);
  const early = [];
  parentPort.on("message", (data) => self.onmessage ? self.onmessage({ data }) : early.push(data));
  import(workerData).then(() => { for (const data of early) self.onmessage({ data }); });
`;
globalThis.Worker = class {
  #w;
  constructor(url) {
    this.#w = new NodeWorker(inWorker, { eval: true, workerData: String(url) });
    this.#w.on("message", (data) => this.onmessage?.({ data }));
    this.#w.on("error", (e) => this.onerror?.(e));
  }
  postMessage(m) { this.#w.postMessage(m); }
  terminate() { return this.#w.terminate(); }
};
globalThis.fetch = async (path) =>
  new Response(await readFile(new URL(path, dir)), { headers: { "content-type": "application/wasm" } });

const timer = setTimeout(() => { console.error("playground: no answer in 60 s"); process.exit(1); }, 60_000);

const { Engine } = await import(new URL("engine.js", dir));
const engine = new Engine();
engine.onCrash = (message) => { console.error("playground: the engine stopped:", message); process.exit(1); };
await engine.start();

const rows = 200_000;
await engine.sample("orders.csv", rows);
await engine.load("names.csv", new Blob(['code,"City, State"\nUS, "Austin, TX"\nDE,Berlin\n']));
await engine.load("broken.csv", new Blob(['a,b\n1,2\n3,"x\n']));

const query = async (sql) => {
  const r = await engine.run(sql);
  assert.equal(r.error, null, sql);
  return new TextDecoder().decode(r.result);
};
const sample = new TextDecoder().decode(await engine.read("orders.csv"));
const swapped = sample.replace(/^([^,\n]*),([^,\n]*)/gm, "$2,$1");

for (const threads of [1, 4]) {
  await engine.setThreads(threads);
  assert.equal(await query("SELECT COUNT(*) FROM 'orders.csv'"), `COUNT(*)\n${rows}\n`);
  assert.equal(await query("SELECT * FROM 'orders.csv'"), sample);
  assert.equal(await query("SELECT customer_id,order_id,country,category,amount,quantity,order_date FROM 'orders.csv'"), swapped);
  assert.equal(await query("SELECT * FROM 'orders.csv' ORDER BY order_id"), sample);
  assert.equal((await query("SELECT country, SUM(amount) FROM 'orders.csv' GROUP BY country")).split("\n").length, 14);
  assert.equal(await query(`SELECT o.order_id, n."City, State" FROM 'orders.csv' o JOIN 'names.csv' n ON o.country = n.code WHERE o.order_id < 0`), 'order_id,"City, State"\n');
  assert.equal(await query(`SELECT "City, State" FROM 'names.csv'`), '"City, State"\n"Austin, TX"\nBerlin\n');
  const broken = await engine.run("SELECT COUNT(*) FROM 'broken.csv'");
  assert.equal(broken.error, "a quoted field is never closed (UnclosedQuote)\nfirst at line 3");
}

clearTimeout(timer);
engine.stop();
console.log("playground: the engine starts and answers, on 1 and 4 threads");

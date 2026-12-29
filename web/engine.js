// The page's handle on the engine: one worker that runs queries and a pool
// of workers that run its threads, all on one shared WebAssembly memory.
import { newShared } from "./wasi.js";

const PAGE = 65536;

export function supported() {
  return typeof SharedArrayBuffer !== "undefined" && self.crossOriginIsolated === true && typeof WebAssembly === "object";
}

export const maxThreads = Math.max(1, Math.min(navigator.hardwareConcurrency || 4, 8));

/** The largest shared memory this browser will reserve, down from wasm32's 4 GB. */
function newMemory(initialPages) {
  for (const max of [65535, 49152, 32768, 16384, 8192]) {
    try {
      return { memory: new WebAssembly.Memory({ initial: initialPages, maximum: max, shared: true }), limit: max * PAGE };
    } catch { /* try a smaller reservation */ }
  }
  throw new Error("This browser could not reserve memory for the engine.");
}

export class Engine {
  #module; #worker; #pool = []; #pending = new Map(); #next = 1;
  threads = maxThreads;
  onProgress = null;
  onCrash = null;

  /** Fetch and compile the module once, then start the workers. */
  async start() {
    if (!this.#module) this.#module = await WebAssembly.compileStreaming(fetch("csvql.wasm"));
    const pool = maxThreads * 2 + 4;
    const shared = newShared(pool);
    const { memory, limit } = newMemory(1024); // 64 MB to start: the module's own minimum (build.zig)
    shared.memory = memory;
    this.memoryLimit = limit;

    const ready = [];
    for (let i = 0; i < pool; i++) {
      const w = new Worker(new URL("./thread-worker.js", import.meta.url), { type: "module", name: `csvql-thread-${i}` });
      ready.push(new Promise((resolve, reject) => {
        w.onmessage = ({ data }) => {
          if (data.type === "ready") resolve();
          else { reject(new Error(data.message)); this.#crashed(data.message); }
        };
        w.onerror = (e) => reject(new Error(e.message || "worker failed to start"));
      }));
      w.postMessage({ module: this.#module, shared, index: i });
      this.#pool.push(w);
    }
    this.#worker = new Worker(new URL("./engine-worker.js", import.meta.url), { type: "module", name: "csvql-engine" });
    this.#worker.onmessage = ({ data }) => this.#message(data);
    this.#worker.onerror = (e) => this.#crashed(e.message || "engine worker failed");
    await Promise.all([...ready, this.#call("init", { module: this.#module, shared, threads: this.threads })]);
  }

  #message(data) {
    if (data.type === "progress") { this.onProgress?.(data); return; }
    const p = this.#pending.get(data.id);
    if (!p) return;
    this.#pending.delete(data.id);
    if (data.error !== undefined) {
      p.reject(new Error(data.error));
      if (data.fatal) this.#crashed(data.error);
    } else p.resolve(data.value);
  }

  #crashed(message) {
    if (!this.#worker) return;
    this.stop();
    this.onCrash?.(message);
  }

  #call(type, body = {}) {
    const id = this.#next++;
    return new Promise((resolve, reject) => {
      this.#pending.set(id, { resolve, reject });
      this.#worker.postMessage({ id, type, ...body });
    });
  }

  /** End every worker. Queries in flight fail; loaded files are gone. */
  stop() {
    this.#worker?.terminate();
    for (const w of this.#pool) w.terminate();
    this.#worker = null; this.#pool = [];
    for (const p of this.#pending.values()) p.reject(new Error("stopped"));
    this.#pending.clear();
  }

  setThreads(n) { this.threads = n; return this.#call("threads", { threads: n }); }
  load(name, blob) { return this.#call("load", { name, blob }); }
  sample(name, rows) { return this.#call("sample", { name, rows }); }
  remove(name) { return this.#call("remove", { name }); }
  read(name) { return this.#call("read", { name }); }
  run(sql) { return this.#call("run", { sql }); }
}

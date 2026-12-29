// One worker of the pool: sleeps on its slot until `thread-spawn` (wasi.js)
// gives it a thread of the engine to run.
import { makeImports, POOL_AT } from "./wasi.js";

self.onmessage = ({ data }) => {
  const { module, shared, index } = data;
  const ctl = new Int32Array(shared.ctl), s = POOL_AT + index * 4;
  const say = (bytes) => console.error("csvql thread:", new TextDecoder().decode(bytes));
  let instance;
  try {
    instance = new WebAssembly.Instance(module, makeImports(shared, { stdout: say, stderr: say, exports: () => instance.exports }));
  } catch (e) {
    self.postMessage({ type: "crash", message: String(e) });
    return;
  }
  self.postMessage({ type: "ready" });
  // From here the worker never returns to its event loop.
  for (;;) {
    // 0 free, 2 being handed a thread, 1 ready to run. Sleeping on "not 0"
    // alone would start on a half-written slot: a spawner can claim this
    // worker (0 → 2) before it is back asleep.
    for (let v; (v = Atomics.load(ctl, s)) !== 1;) Atomics.wait(ctl, s, v);
    try {
      instance.exports.wasi_thread_start(ctl[s + 1], ctl[s + 2]);
    } catch (e) {
      // A trap leaves the thread unjoined: the page restarts the engine.
      self.postMessage({ type: "crash", message: String(e) });
      return;
    }
    Atomics.store(ctl, s, 0);
  }
};

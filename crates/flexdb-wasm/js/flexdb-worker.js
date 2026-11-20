// Worker side of FlexWorkerEngine (flexdb-client.js), on the threads build's shared memory.
//   role "engine":  owns the FlexEngine — the store and the SQL session.
//   role "decoder": decodes shard files into shared memory for the engine to adopt.
import init, { FlexEngine, decodeShard, releaseDecoded, wasmMemory } from "./flexdb_wasm.js";

// Named engines in this worker ("main" is created at init). Extra engines share the
// memory and thread — e.g. a planner holding schema-only tables.
const engines = new Map();

const handlers = {
  async init({ module, memory: shared, role, budget, queryMemory }) {
    // The engine creates the shared memory; decoders attach to it.
    await init({ module_or_path: module, memory: shared });
    if (role === "engine") engines.set("main", new FlexEngine(budget, queryMemory));
    return { memory: wasmMemory() };
  },
  newEngine({ name, budget, queryMemory }) {
    if (!engines.has(name)) engines.set(name, new FlexEngine(budget, queryMemory));
  },
  async decode({ manifest, bytes, url, windowFrom, windowCount }) {
    if (!bytes) {
      const res = await fetch(url);
      if (!res.ok) throw new Error(`fetch ${url}: ${res.status}`);
      bytes = new Uint8Array(await res.arrayBuffer());
    }
    return decodeShard(manifest, bytes, windowFrom, windowCount);
  },
  release({ handle }) {
    releaseDecoded(handle);
  },
  call({ engine = "main", method, args }) {
    const e = engines.get(engine);
    if (!e) throw new Error(`no engine ${engine}`);
    return e[method](...args);
  },
};

self.onmessage = async ({ data: { id, type, ...msg } }) => {
  try {
    const result = await handlers[type](msg);
    // Results in shared memory (views) are shared by postMessage; private buffers
    // (e.g. Arrow IPC query results) are transferred rather than copied.
    const transfer =
      ArrayBuffer.isView(result) && !(result.buffer instanceof SharedArrayBuffer) ? [result.buffer] : [];
    self.postMessage({ id, result }, transfer);
  } catch (err) {
    // A trap (e.g. out of memory) leaves this instance unusable; say so.
    const fatal = err instanceof WebAssembly.RuntimeError;
    self.postMessage({ id, error: String(err?.message ?? err), fatal });
  }
};

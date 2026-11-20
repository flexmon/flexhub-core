/**
 * FlexWorkerEngine — flexdb-wasm off the main thread, on shared memory.
 *
 * The engine (store + SQL) runs in a worker and shards decode in a pool of workers,
 * all on one shared WebAssembly.Memory. The main thread runs no wasm at all, so a
 * long query or a shard decode never blocks a frame. Views still cost nothing: a
 * typed array over shared memory, posted from the engine, arrives here viewing the
 * same bytes — hand it straight to `GPUQueue.writeBuffer`. Shared memory never
 * detaches when it grows, so views stay valid until their shard is released.
 *
 * Needs the threads build (`pkg-threads/`) and a cross-origin isolated page
 * (`Cross-Origin-Opener-Policy: same-origin` and `Cross-Origin-Embedder-Policy:
 * require-corp` or `credentialless`). Every method is async; names and arguments
 * match FlexEngine's.
 */

class Rpc {
  constructor(worker) {
    this.worker = worker;
    this.pending = new Map();
    this.nextId = 1;
    this.busy = 0;
    this.dead = null;
    worker.onmessage = ({ data: { id, result, error, fatal } }) => {
      const p = this.pending.get(id);
      this.pending.delete(id);
      this.busy--;
      if (fatal) this.dead = error;
      if (error === undefined) p.resolve(result);
      else p.reject(new Error(error));
    };
    worker.onerror = (e) => {
      this.dead = e.message || "worker error";
      for (const p of this.pending.values()) p.reject(new Error(this.dead));
      this.pending.clear();
    };
  }

  send(type, msg = {}, transfer = []) {
    if (this.dead) return Promise.reject(new Error(`flexdb worker is unusable: ${this.dead}`));
    const id = this.nextId++;
    this.busy++;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.worker.postMessage({ id, type, ...msg }, transfer);
    });
  }
}

/** The buffer to transfer for a byte array, when it owns all of it (else it is copied). */
function transferable(bytes) {
  const buf = bytes?.buffer;
  return buf instanceof ArrayBuffer && bytes.byteOffset === 0 && bytes.byteLength === buf.byteLength ? [buf] : [];
}

async function fetchBytes(url) {
  const res = await fetch(url);
  if (!res.ok) throw new Error(`fetch ${url}: ${res.status}`);
  return new Uint8Array(await res.arrayBuffer());
}

export class FlexWorkerEngine {
  /**
   * @param {Object} [opts]
   * @param {number} [opts.decoders] — decode workers (default: cores − 2, 1..4; 0 for SQL only)
   * @param {number} [opts.budget] — store budget in bytes (FlexEngine default: 3.25 GiB)
   * @param {number} [opts.queryMemory] — query working-memory cap (default: 512 MiB)
   * @param {string|URL} [opts.wasmUrl] — threads-build wasm (default: next to this file)
   */
  static async create({ decoders, budget, queryMemory, wasmUrl } = {}) {
    if (!globalThis.crossOriginIsolated) {
      throw new Error("FlexWorkerEngine needs a cross-origin isolated page (COOP same-origin + COEP)");
    }
    const n = decoders ?? Math.max(1, Math.min(4, (navigator.hardwareConcurrency || 4) - 2));
    const module = await WebAssembly.compileStreaming(fetch(wasmUrl ?? new URL("./flexdb_wasm_bg.wasm", import.meta.url)));
    const spawn = () => new Rpc(new Worker(new URL("./flexdb-worker.js", import.meta.url), { type: "module" }));
    const engine = spawn();
    const { memory } = await engine.send("init", { module, role: "engine", budget, queryMemory });
    const pool = Array.from({ length: n }, spawn);
    await Promise.all(pool.map((w) => w.send("init", { module, memory, role: "decoder" })));
    return new FlexWorkerEngine(engine, pool, memory);
  }

  constructor(engine, pool, memory) {
    this._engine = engine;
    this._pool = pool;
    /** The shared WebAssembly.Memory every view points into. */
    this.memory = memory;
    this._manifests = new Map();
  }

  /** Call any FlexEngine method in the engine worker. Arguments are copied. */
  call(method, ...args) {
    return this._engine.send("call", { method, args });
  }

  /**
   * Like `call`, transferring the given buffers to the worker instead of copying them
   * (they are detached here afterwards) — for large byte arguments.
   * @param {string} method
   * @param {Array} args
   * @param {Transferable[]} transfer
   */
  callTransfer(method, args, transfer) {
    return this._engine.send("call", { method, args }, transfer);
  }

  /**
   * Another FlexEngine in the engine worker (same memory and thread), e.g. a planner
   * with schema-only tables. Returns `{ call(method, ...args) }`.
   * @param {string} name
   * @param {{budget?: number, queryMemory?: number}} [opts]
   */
  async engine(name, { budget, queryMemory } = {}) {
    await this._engine.send("newEngine", { name, budget, queryMemory });
    return {
      call: (method, ...args) => this._engine.send("call", { engine: name, method, args }),
      callTransfer: (method, args, transfer) => this._engine.send("call", { engine: name, method, args }, transfer),
    };
  }

  async openDataset(name, manifestJson, base) {
    const rows = await this.call("openDataset", name, manifestJson, base);
    this._manifests.set(name, manifestJson);
    return rows;
  }

  /** Open a dataset unless it is already open (shared by several consumers). Resolves to whether it opened. */
  async ensureDataset(name, manifestJson, base) {
    const opened = await this.call("ensureDataset", name, manifestJson, base);
    if (!this._manifests.has(name)) this._manifests.set(name, manifestJson);
    return opened;
  }

  closeDataset(name) {
    this._manifests.delete(name);
    return this.call("closeDataset", name);
  }

  /**
   * Fetch (if given a URL) and decode a shard in a decode worker, then adopt it into
   * dataset `name` without copying. Room is reserved first, so concurrent loads
   * can't exhaust memory. Bytes passed in are transferred to the worker.
   * @param {string} name
   * @param {{bytes?: Uint8Array, url?: string}} source
   * @param {number} firstEpoch — the shard file's first global epoch
   * @param {number} epochCount — epochs in the shard (or in the window)
   * @param {{windowFrom?: number, windowCount?: number, retain?: boolean}} [opts] — an epoch
   *        window, and whether to retain the shard as it is adopted (so nothing evicts it
   *        before you use its views)
   * @returns {Promise<number>} rows added
   */
  async loadShard(name, { bytes, url }, firstEpoch, epochCount, { windowFrom, windowCount, retain } = {}) {
    const manifest = this._manifests.get(name);
    if (!manifest) throw new Error(`no dataset ${name}`);
    if (!this._pool.length) {
      // No decode workers: decode in the engine worker (fine for small shards).
      if (!bytes) bytes = await fetchBytes(url);
      const reserved = await this.call("beginIngest", name, windowCount ?? epochCount);
      let rows;
      try {
        rows = await this.call("addShard", name, bytes, firstEpoch, windowFrom, windowCount);
      } finally {
        await this.call("endIngest", reserved);
      }
      if (retain) await this.call("retainShard", name, firstEpoch + (windowFrom ?? 0));
      return rows;
    }
    const reserved = await this.call("beginIngest", name, windowCount ?? epochCount);
    let handle;
    try {
      const worker = this._pool.reduce((a, b) => (b.busy < a.busy ? b : a));
      handle = await worker.send("decode", { manifest, bytes, url, windowFrom, windowCount }, bytes ? [bytes.buffer] : []);
    } catch (err) {
      await this.call("endIngest", reserved);
      throw err;
    }
    return this.call("adoptShard", name, handle, firstEpoch, reserved, !!retain); // consumes the handle
  }

  /**
   * Store Arrow IPC bytes (e.g. a FlexDB result) as dataset `name` in the store,
   * queryable as a SQL table. `bytes` is transferred (detached here). Resolves to rows.
   * @param {string} name
   * @param {Uint8Array} bytes
   * @param {{retain?: boolean}} [opts] — hold it so the store never evicts it
   */
  openArrowDataset(name, bytes, { retain = false } = {}) {
    return this.callTransfer("openArrowDataset", [name, bytes, retain], transferable(bytes));
  }

  /** Append Arrow IPC bytes with the same columns to Arrow dataset `name`. `bytes` is transferred. Resolves to rows added. */
  appendArrow(name, bytes) {
    return this.callTransfer("appendArrow", [name, bytes], transferable(bytes));
  }

  /** Run SQL; resolves to Arrow IPC stream bytes (transferred, not copied). */
  query(sql) {
    return this.call("query", sql);
  }

  queryJson(sql, maxRows) {
    return this.call("queryJson", sql, maxRows);
  }

  /** Typed array over shared memory for `count` epochs of a column (valid while the shard is retained). */
  viewRange(name, column, firstEpoch, count) {
    return this.call("viewRange", name, column, firstEpoch, count);
  }

  view(name, column, epoch) {
    return this.call("view", name, column, epoch);
  }

  /** `{ column: view }` for several columns of `count` epochs (one round trip). */
  viewColumns(name, columns, firstEpoch, count) {
    return this.call("viewColumns", name, columns, firstEpoch, count);
  }

  /** `{ codes: Uint32Array, values: string[] }` for a dictionary column (a copy; nulls as 0xFFFFFFFF). */
  dictionaryCodes(name, column, firstEpoch, count) {
    return this.call("dictionaryCodes", name, column, firstEpoch, count);
  }

  /** Stop every worker. The engine's data is gone afterwards. */
  terminate() {
    for (const w of [this._engine, ...this._pool]) w.worker.terminate();
  }
}

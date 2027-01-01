// The host side of the csvql WebAssembly module: a WASI file layer whose
// files are byte ranges of the module's own (shared) memory, and
// `thread-spawn` over a pool of workers that were started ahead of time.
//
// Every thread (the engine worker and each pool worker) builds its own
// imports from the same shared state, so a file one thread opens can be read
// by another:
//
//   memory  WebAssembly.Memory, shared
//   ctl     Int32Array   [0] last thread id, [1] pool size,
//                        then 4 per pool worker: state, tid, arg, ready
//   ftab    SharedArrayBuffer, FILES entries of ENTRY bytes: the loaded files
//           and the scratch files the engine makes for itself (a staged
//           join, a subquery's result). Both live in the module's memory.
//   fdt     Int32Array   2 per descriptor: file index + 1, read position

export const FILES = 32;
export const ENTRY = 288; // state u32, ptr u32, len u32, nameLen u32, cap u32, name[268]
const NAME_AT = 20;
// An entry's state. A scratch file is the engine's own: writable, and gone
// after the query. Unlinked, it has no name but its open descriptors still work.
const FREE = 0, LOADED = 1, SCRATCH = 2, UNLINKED = 3;
export const FDS = 128;
export const POOL_AT = 8; // first pool slot in ctl
export const FIRST_FD = 4; // 0-2 are stdio, 3 is the preopened "/"

const ERRNO = { BADF: 8, EXIST: 20, NOENT: 44, NOSPC: 51, NOSYS: 52, NOTSUP: 58, SPIPE: 70 };
const DIR = 3, CHAR = 2, FILE = 4;

const enc = new TextEncoder();
const dec = new TextDecoder();

export function newShared(pool) {
  const ctl = new Int32Array(new SharedArrayBuffer((POOL_AT + pool * 4) * 4));
  ctl[1] = pool;
  return {
    ctl: ctl.buffer,
    ftab: new SharedArrayBuffer(FILES * ENTRY),
    fdt: new SharedArrayBuffer(FDS * 2 * 4),
  };
}

/** The loaded files: [{ index, name, ptr, len }]. */
export function listFiles(ftab) {
  const dv = new DataView(ftab), u8 = new Uint8Array(ftab), out = [];
  for (let i = 0; i < FILES; i++) {
    const o = i * ENTRY;
    const state = dv.getUint32(o, true);
    if (state !== LOADED && state !== SCRATCH) continue;
    const n = dv.getUint32(o + 12, true);
    out.push({ index: i, scratch: state === SCRATCH, name: dec.decode(u8.slice(o + NAME_AT, o + NAME_AT + n)), ptr: dv.getUint32(o + 4, true), len: dv.getUint32(o + 8, true) });
  }
  return out;
}

/** Add a file; returns its index, or -1 when the table is full or the name too long. */
export function addFile(ftab, name, ptr, len, state = LOADED) {
  const dv = new DataView(ftab), u8 = new Uint8Array(ftab), bytes = enc.encode(name);
  if (bytes.length > ENTRY - NAME_AT) return -1;
  for (let i = 0; i < FILES; i++) {
    const o = i * ENTRY;
    if (dv.getUint32(o, true) !== FREE) continue;
    dv.setUint32(o + 4, ptr, true); dv.setUint32(o + 8, len, true); dv.setUint32(o + 12, bytes.length, true);
    dv.setUint32(o + 16, len, true);
    u8.set(bytes, o + NAME_AT);
    dv.setUint32(o, state, true);
    return i;
  }
  return -1;
}

/** Free every scratch file. Call between queries, with the module's `csvql_free`. */
export function sweepScratch(ftab, free) {
  const dv = new DataView(ftab);
  for (let i = 0; i < FILES; i++) {
    const o = i * ENTRY, state = dv.getUint32(o, true);
    if (state !== SCRATCH && state !== UNLINKED) continue;
    const ptr = dv.getUint32(o + 4, true), cap = dv.getUint32(o + 16, true);
    if (cap) free(ptr, cap);
    dv.setUint32(o, FREE, true);
  }
}

export function removeFile(ftab, index) {
  new DataView(ftab).setUint32(index * ENTRY, 0, true);
}

/**
 * The imports of one instance.
 *   stdout(bytes), stderr(bytes): called with a private copy of what was written
 *   exports(): the instance's exports, once it exists (scratch files allocate)
 */
export function makeImports(shared, { stdout, stderr, exports }) {
  const { memory } = shared;
  const ctl = new Int32Array(shared.ctl);
  const fdt = new Int32Array(shared.fdt), pos = new Uint32Array(shared.fdt);
  // A shared memory's buffer is replaced when it grows: never keep a view.
  const u8 = () => new Uint8Array(memory.buffer);
  const dv = () => new DataView(memory.buffer);
  const text = (p, n) => dec.decode(u8().slice(p, p + n));

  const norm = (path) => path.replace(/^(\.?\/)+/, "");
  const lookup = (path) => { const name = norm(path); return listFiles(shared.ftab).find((f) => f.name === name); };
  const tab = () => new DataView(shared.ftab);
  const open = (fd) => {
    const i = fd - FIRST_FD;
    if (i < 0 || i >= FDS) return null;
    const k = Atomics.load(fdt, 2 * i);
    if (k <= 0) return null;
    const o = (k - 1) * ENTRY, t = tab();
    return { slot: 2 * i + 1, entry: o, ptr: t.getUint32(o + 4, true), len: t.getUint32(o + 8, true), writable: t.getUint32(o, true) !== LOADED };
  };
  const eachIov = (iovs, n, f) => {
    let total = 0;
    for (let i = 0; i < n; i++) {
      const d = dv(), p = d.getUint32(iovs + 8 * i, true), l = d.getUint32(iovs + 8 * i + 4, true);
      const done = f(p, l);
      total += done;
      if (done < l) break;
    }
    return total;
  };
  const stat = (buf, type, size) => {
    u8().fill(0, buf, buf + 64);
    const d = dv();
    d.setUint8(buf + 16, type);
    d.setBigUint64(buf + 24, 1n, true);
    d.setBigUint64(buf + 32, BigInt(size), true);
  };
  const readAt = (f, at, iovs, n) => eachIov(iovs, n, (p, l) => {
    const c = Math.max(0, Math.min(l, f.len - at));
    if (c > 0) u8().copyWithin(p, f.ptr + at, f.ptr + at + c);
    at += c;
    return c;
  });

  // Write to a scratch file at `at`, growing it. Returns the bytes written, or -1.
  const writeAt = (fd, at, iovs, n) => {
    const f = open(fd);
    if (!f || !f.writable) return -1;
    return eachIov(iovs, n, (p, l) => {
      const t = tab(), o = f.entry;
      let ptr = t.getUint32(o + 4, true), len = t.getUint32(o + 8, true), cap = t.getUint32(o + 16, true);
      if (at + l + 64 > cap) {
        const want = Math.max(cap * 2, at + l + 64, 1 << 16);
        const next = exports().csvql_alloc(want) >>> 0;
        if (!next) return 0;
        if (len) u8().copyWithin(next, ptr, ptr + len);
        if (cap) exports().csvql_free(ptr, cap);
        ptr = next; cap = want;
        t.setUint32(o + 4, ptr, true); t.setUint32(o + 16, cap, true);
      }
      if (at > len) u8().fill(0, ptr + len, ptr + at);
      u8().copyWithin(ptr + at, p, p + l);
      at += l;
      if (at > len) t.setUint32(o + 8, at, true);
      return l;
    });
  };

  const wasi = {
    fd_prestat_get(fd, buf) {
      if (fd !== 3) return ERRNO.BADF;
      dv().setUint8(buf, 0); dv().setUint32(buf + 4, 1, true);
      return 0;
    },
    fd_prestat_dir_name(fd, p) { u8()[p] = 47; return 0; },
    fd_fdstat_get(fd, buf) {
      if (fd > 3 && !open(fd)) return ERRNO.BADF;
      u8().fill(0, buf, buf + 24);
      const d = dv();
      d.setUint8(buf, fd === 3 ? DIR : fd < 3 ? CHAR : FILE);
      d.setBigUint64(buf + 8, ~0n & 0xffffffffffffffffn, true);
      d.setBigUint64(buf + 16, ~0n & 0xffffffffffffffffn, true);
      return 0;
    },
    fd_filestat_get(fd, buf) {
      if (fd < 3) { stat(buf, CHAR, 0); return 0; }
      if (fd === 3) { stat(buf, DIR, 0); return 0; }
      const f = open(fd);
      if (!f) return ERRNO.BADF;
      stat(buf, FILE, f.len);
      return 0;
    },
    // ftruncate. The engine only ever shortens a scratch file; writes grow one.
    fd_filestat_set_size(fd, size) {
      const f = open(fd);
      if (!f) return ERRNO.BADF;
      if (!f.writable || Number(size) > f.len) return ERRNO.NOTSUP;
      tab().setUint32(f.entry + 8, Number(size), true);
      return 0;
    },
    path_filestat_get(fd, flags, p, n, buf) {
      const f = lookup(text(p, n));
      if (!f) return ERRNO.NOENT;
      stat(buf, FILE, f.len);
      return 0;
    },
    path_open(dirfd, dirflags, p, n, oflags, rightsBase, rightsInh, fdflags, out) {
      const path = text(p, n);
      let f = lookup(path);
      if (!f) {
        // Only the engine's own scratch files are ever created (memfile.zig).
        if (!(oflags & 1)) return ERRNO.NOENT;
        const index = addFile(shared.ftab, norm(path), 0, 0, SCRATCH);
        if (index < 0) return ERRNO.NOSYS;
        f = { index, scratch: true };
      } else if (oflags & 4) return ERRNO.EXIST;
      else if (oflags & 8) { // O_TRUNC
        if (!f.scratch) return ERRNO.NOTSUP; // a loaded file is read-only
        tab().setUint32(f.index * ENTRY + 8, 0, true);
      }
      for (let i = 0; i < FDS; i++) {
        if (Atomics.compareExchange(fdt, 2 * i, 0, f.index + 1) !== 0) continue;
        pos[2 * i + 1] = 0;
        dv().setUint32(out, FIRST_FD + i, true);
        return 0;
      }
      return ERRNO.NOSYS;
    },
    fd_close(fd) {
      if (fd >= FIRST_FD && fd < FIRST_FD + FDS) Atomics.store(fdt, 2 * (fd - FIRST_FD), 0);
      return 0;
    },
    fd_read(fd, iovs, n, nread) {
      const f = open(fd);
      if (!f) return ERRNO.BADF;
      const got = readAt(f, pos[f.slot], iovs, n);
      pos[f.slot] += got;
      dv().setUint32(nread, got, true);
      return 0;
    },
    fd_pread(fd, iovs, n, offset, nread) {
      const f = open(fd);
      if (!f) return ERRNO.BADF;
      dv().setUint32(nread, readAt(f, Number(offset), iovs, n), true);
      return 0;
    },
    fd_seek(fd, offset, whence, result) {
      const f = open(fd);
      if (!f) return fd < 3 ? ERRNO.SPIPE : ERRNO.BADF;
      const base = whence === 0 ? 0 : whence === 1 ? pos[f.slot] : f.len;
      pos[f.slot] = base + Number(offset);
      dv().setBigUint64(result, BigInt(pos[f.slot]), true);
      return 0;
    },
    fd_write(fd, iovs, n, nwritten) {
      if (fd >= FIRST_FD) {
        const f = open(fd);
        if (!f) return ERRNO.BADF;
        const wrote = writeAt(fd, pos[f.slot], iovs, n);
        if (wrote < 0) return ERRNO.NOTSUP;
        pos[f.slot] += wrote;
        dv().setUint32(nwritten, wrote, true);
        return wrote === 0 && n > 0 && dv().getUint32(iovs + 4, true) > 0 ? ERRNO.NOSPC : 0;
      }
      const total = eachIov(iovs, n, (p, l) => {
        const copy = u8().slice(p, p + l);
        if (fd === 1) stdout(copy); else stderr(copy);
        return l;
      });
      dv().setUint32(nwritten, total, true);
      return 0;
    },
    fd_pwrite(fd, iovs, n, offset, nwritten) {
      const wrote = writeAt(fd, Number(offset), iovs, n);
      if (wrote < 0) return ERRNO.NOTSUP;
      dv().setUint32(nwritten, wrote, true);
      return 0;
    },
    path_readlink() { return ERRNO.NOTSUP; },
    path_remove_directory() { return ERRNO.NOTSUP; },
    path_unlink_file(fd, p, n) {
      const f = lookup(text(p, n));
      if (!f) return ERRNO.NOENT;
      if (!f.scratch) return ERRNO.NOTSUP;
      tab().setUint32(f.index * ENTRY, UNLINKED, true); // freed by sweepScratch
      return 0;
    },
    clock_time_get(id, precision, out) {
      const ms = id === 0 ? performance.timeOrigin + performance.now() : performance.now();
      dv().setBigUint64(out, BigInt(Math.round(ms * 1e6)), true);
      return 0;
    },
    random_get(p, n) {
      const tmp = new Uint8Array(n); // getRandomValues refuses shared memory
      crypto.getRandomValues(tmp);
      u8().set(tmp, p);
      return 0;
    },
    environ_sizes_get(count, size) { dv().setUint32(count, 0, true); dv().setUint32(size, 0, true); return 0; },
    environ_get() { return 0; },
    proc_exit(code) { throw new Error("csvql: proc_exit " + code); },
  };

  return {
    wasi_snapshot_preview1: wasi,
    wasi: {
      // Must answer at once, so it hands the thread to a worker that is
      // already running and asleep on its slot. A worker that has just
      // finished may not have marked itself free yet: wait a little for one.
      "thread-spawn"(arg) {
        const pool = ctl[1];
        for (let attempt = 0; attempt < 200; attempt++) {
          for (let i = 0; i < pool; i++) {
            const s = POOL_AT + i * 4;
            if (Atomics.compareExchange(ctl, s, 0, 2) !== 0) continue;
            const tid = (Atomics.add(ctl, 0, 1) + 1) & 0x1fffffff || 1;
            ctl[s + 1] = tid; ctl[s + 2] = arg;
            Atomics.store(ctl, s, 1);
            Atomics.notify(ctl, s);
            return tid;
          }
          Atomics.wait(ctl, 2, 0, 1); // ctl[2] is never written: a 1 ms sleep
        }
        return -1;
      },
    },
    env: {
      memory,
      // file_map.zig's stand-in for mmap: where the open file's bytes are.
      csvql_map(fd) { const f = open(fd); return f ? f.ptr : 0; },
    },
  };
}

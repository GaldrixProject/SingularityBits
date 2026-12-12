#!/usr/bin/env node
/**
 * Crash probe for the ssb bridge (manual, not part of `cargo test`).
 *
 * Mounts the plugin against a throwaway root, flushes one event, appends a
 * second one WITHOUT flushing, kills the bridge, relaunches it, and checks that
 *   - stat/read recover the flushed state (no corruption),
 *   - the unflushed event is gone (it was never durable),
 *   - the session can still be reopened for writing.
 *
 * It calls `pkill -f 'ssb-bridge --serve'`, so run it only while no other dsh
 * instance is using this build of the bridge.
 *
 * Usage (from session_storage_dsh/js):
 *   cargo build --release --manifest-path ../../Cargo.toml -p session_storage_dsh --bin ssb-bridge
 *   node test-crash.mjs [path/to/ssb-bridge]
 */
import { execSync } from 'node:child_process';
import { Context } from '@deepseek-ai/cordis';
import * as plugin from './lib/index.js';

const BIN = process.argv[2] || new URL('../../target/release/ssb-bridge', import.meta.url).pathname;
const root = `/tmp/ssb-crash-probe-${Date.now()}`;
const settle = (ms) => new Promise((r) => setTimeout(r, ms));

const mount = async () => {
  const ctx = new Context();
  await ctx.plugin(plugin, { root, binary: BIN });
  await settle(900);
  return ctx.get('sessionPersistence');
};

let p = await mount();
const h = await p.create({ version: 4, id: 'crashme', createdAt: Date.now(), isSeeded: false });
await h.append([{ type: 'turn/start', seq: 0, time: Date.now(), data: { turn: 1 } }]);
await h.flush();
console.log('[crash] flushed 1 event (durable)');

await h.append([{ type: 'turn/start', seq: 1, time: Date.now(), data: { turn: 2 } }]);
console.log('[crash] appended 1 event (not flushed)');
try {
  execSync("pkill -f 'ssb-bridge --serve'");
} catch {}
await settle(700);

p = await mount();
const snap = await p.stat('crashme');
console.log('[crash] durable eventCount =', snap?.eventCount, '(expect 1)');

const rh = await p.open('crashme', 'read');
const seqs = (await rh.read(0)).events.map((e) => e.seq);
await rh.close();
console.log('[crash] read back seqs =', JSON.stringify(seqs));

let writable;
try {
  const wh = await p.open('crashme', 'write');
  await wh.close();
  writable = 'yes';
} catch (e) {
  writable = e.name;
}
console.log('[crash] reopen for write =', writable);

const ok =
  snap?.eventCount === 1 && JSON.stringify(seqs) === '[0]' && writable === 'yes';
console.log('[crash]', ok ? 'PASS' : 'FAIL');
try {
  execSync(`rm -rf '${root}'`);
} catch {}
process.exit(ok ? 0 : 1);

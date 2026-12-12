#!/usr/bin/env node
/**
 * dsh-migrate: import a dsh JSONL session store into the per-workspace
 * tar+zstd+sqlite store.
 *
 * Source layout:
 *   <sessions>/<encoded-cwd>/<session-id>/session.v4.jsonl.zstd
 *   line 0 is the header; the rest are events. The header carries the real cwd.
 *
 * Target:
 *   <cwd>/.singularity/store/v1/session/<id>/{history.tar,index.sqlite3}
 *   <DSH_HOME>/storages/ssb-attachments/{data.tar,index.sqlite3}  (shared, sha1)
 *   <DSH_HOME>/storages/ssb-workspaces.json                       (manifest)
 *
 * Attachments are the part that rewrites messages. Source logs reference an
 * image as content[i].attachment.attachmentId holding a sha256 id stored under
 * attachments/v1/objects/. The target archive is content-addressed by sha1, so
 * the importer stores the bytes, learns the new sha1 id, and REWRITES every
 * reference in the event payload. Without that rewrite a migrated log would
 * name an id that fails the hash check on read.
 *
 * Atomicity is per session: decode, parse, contiguity, attachment migration and
 * the rewrite all happen BEFORE the first append, so a session is either fully
 * written or not written at all. The source store is never modified.
 */
import { spawn } from 'node:child_process'
import { createInterface } from 'node:readline'
import { existsSync, readdirSync, readFileSync } from 'node:fs'
import { join, resolve, dirname } from 'node:path'
import { homedir } from 'node:os'
import { createHash } from 'node:crypto'
import zlib from 'node:zlib'
import { fileURLToPath } from 'node:url'


const USAGE = 'dsh-migrate [--source dir] [--dsh-home dir] [--bridge path] ' +
  '[--only id] [--limit n] [--force] [--dry-run] [--verbose]'

function parseArgs(argv) {
  const o = { source: '', dshHome: '', bridge: '', only: [], limit: 0, force: false, dryRun: false, verbose: false }
  for (let i = 0; i < argv.length; i += 1) {
    const a = argv[i]
    const next = () => { i += 1; if (i >= argv.length) throw new Error(a + ' needs a value'); return argv[i] }
    if (a === '--source') o.source = next()
    else if (a === '--dsh-home') o.dshHome = next()
    else if (a === '--bridge') o.bridge = next()
    else if (a === '--only') o.only.push(next())
    else if (a === '--limit') o.limit = Number(next())
    else if (a === '--force') o.force = true
    else if (a === '--dry-run') o.dryRun = true
    else if (a === '--verbose') o.verbose = true
    else throw new Error('unknown argument ' + a)
  }
  return o
}

/** Walk the source store; the id comes from the header, never the directory. */
function discoverSessions(root) {
  const found = []
  const walk = (dir, depth) => {
    let entries
    try { entries = readdirSync(dir, { withFileTypes: true }) } catch { return }
    for (const e of entries) {
      const full = join(dir, e.name)
      if (e.isDirectory()) { if (depth < 3) walk(full, depth + 1) }
      else if (e.isFile() && /^session\.v\d+\.jsonl\.zst(d)?$/.test(e.name)) found.push(full)
    }
  }
  walk(root, 0)
  return found.sort()
}

/** Parse one log into header plus events, failing loudly on damage. */
async function parseLog(path) {
  const raw = readFileSync(path)
  // Source logs are MULTI-FRAME zstd: frame 0 holds the header line and each
  // later frame holds a batch of events. zstdDecompressSync decodes only the
  // first frame, which silently reduced a 54k-event session to its 200-byte
  // header. A stream reader walks every frame in order.
  const bytes = path.endsWith('.zstd') ? await decompressAllFrames(raw) : raw
  const lines = bytes.toString('utf8').split('\n').filter((l) => l.length > 0)
  if (lines.length === 0) throw new Error('empty log')
  const header = JSON.parse(lines[0])
  if (header.type !== 'session') throw new Error('first line is not a session header')
  const events = lines.slice(1).map((l, i) => {
    try { return JSON.parse(l) } catch (e) { throw new Error('line ' + (i + 2) + ' is not JSON: ' + e.message) }
  })
  for (let i = 0; i < events.length; i += 1) {
    if (events[i].seq !== i) throw new Error('expected seq ' + i + ' but found ' + events[i].seq)
  }
  return { header, events }
}

/**
 * Collect every attachment id referenced anywhere in a payload.
 *
 * Walks the whole value rather than a fixed list of event types: an image can
 * sit inside a message content array, inside a tool result, or inside a shape
 * added later. Anything carrying an attachmentId is a reference.
 */
function collectAttachmentIds(value, out = new Set()) {
  if (Array.isArray(value)) { for (const v of value) collectAttachmentIds(v, out) }
  else if (value !== null && typeof value === 'object') {
    const id = value.attachmentId
    if (typeof id === 'string' && id.length > 0) out.add(id)
    for (const v of Object.values(value)) collectAttachmentIds(v, out)
  }
  return out
}

/**
 * Rewrite every attachment reference in a payload using a mapping.
 *
 * The byte content is unchanged; only the durable identity moves from the
 * source sha256 id to the target sha1 id, so the migrated log stays
 * verifiable against the shared archive.
 */
function rewriteAttachmentIds(value, mapping) {
  if (Array.isArray(value)) return value.map((v) => rewriteAttachmentIds(v, mapping))
  if (value !== null && typeof value === 'object') {
    const next = {}
    for (const [k, v] of Object.entries(value)) {
      if (k === 'attachmentId' && typeof v === 'string' && mapping.has(v)) next[k] = mapping.get(v)
      else next[k] = rewriteAttachmentIds(v, mapping)
    }
    return next
  }
  return value
}

/** A minimal NDJSON client for one bridge process. */
class Bridge {
  #child
  #pending = new Map()
  #nextId = 1
  #closed = false
  constructor(binary) {
    this.#child = spawn(binary, ['--serve'], { stdio: ['pipe', 'pipe', 'inherit'] })
    createInterface({ input: this.#child.stdout }).on('line', (line) => {
      let msg
      try { msg = JSON.parse(line) } catch { return }
      const w = this.#pending.get(msg.id)
      if (w === undefined) return
      this.#pending.delete(msg.id)
      if (msg.error) w.reject(new Error(msg.error.kind + ': ' + (msg.error.detail || '')))
      else w.resolve(msg.result)
    })
    const fail = (e) => {
      if (this.#closed) return
      this.#closed = true
      for (const [, w] of this.#pending) w.reject(e)
      this.#pending.clear()
    }
    this.#child.on('exit', () => fail(new Error('bridge exited')))
    this.#child.on('error', fail)
  }
  call(method, params) {
    if (this.#closed) return Promise.reject(new Error('bridge closed'))
    return new Promise((res, rej) => {
      const id = this.#nextId++
      this.#pending.set(id, { resolve: res, reject: rej })
      this.#child.stdin.write(JSON.stringify({ id, method, params }) + '\n')
    })
  }
  close() { this.#closed = true; this.#child.stdin.end(); this.#child.kill() }
}

/** Map a source attachment id to its object file under the v1 store. */
function objectPath(attachmentsRoot, id) {
  const hex = id.includes(":") ? id.slice(id.indexOf(":") + 1) : id
  return join(attachmentsRoot, "objects", hex.slice(0, 2), hex)
}

/** Guess the media type from the bytes, which is all the target needs. */
function mediaTypeOf(bytes) {
  const head8 = bytes.subarray(0, 8).toString("latin1")
  if (head8 === "\x89PNG\r\n\x1a\n") return "image/png"
  if (bytes[0] === 0xff && bytes[1] === 0xd8) return "image/jpeg"
  if (bytes.subarray(0, 3).toString("latin1") === "GIF") return "image/gif"
  if (bytes.subarray(0, 4).toString("latin1") === "RIFF" && bytes.subarray(8, 12).toString("latin1") === "WEBP") return "image/webp"
  return "application/octet-stream"
}

async function main() {
  let opts
  try { opts = parseArgs(process.argv.slice(2)) }
  catch (e) { console.error("dsh-migrate: " + e.message); process.exit(2) }

  const here = dirname(fileURLToPath(import.meta.url))
  const dshHome = resolve(opts.dshHome || process.env.DSH_HOME || join(homedir(), ".dsh"))
  const sourceRoot = resolve(opts.source || join(dshHome, "sessions"))
  const bridgePath = resolve(opts.bridge || join(here, "..", "..", "target", "release", "ssb-bridge"))
  const attachmentsRoot = join(dshHome, "attachments", "v1")

  if (!existsSync(sourceRoot)) { console.error("dsh-migrate: source not found: " + sourceRoot); process.exit(2) }
  if (!existsSync(bridgePath)) { console.error("dsh-migrate: bridge not found: " + bridgePath); process.exit(2) }

  const logs = discoverSessions(sourceRoot)
  console.log("source : " + sourceRoot)
  console.log("target : <cwd>/.singularity/store/v1")
  console.log("found  : " + logs.length + " session logs")
  if (opts.dryRun) console.log("mode   : DRY RUN, nothing will be written")

  const bridge = opts.dryRun ? undefined : new Bridge(bridgePath)
  const stats = { imported: 0, skipped: 0, failed: 0, events: 0, attachments: 0 }

  for (const path of logs) {
    let parsed
    try { parsed = await parseLog(path) }
    catch (e) { stats.failed += 1; console.error("  FAIL  " + path + ": " + e.message); continue }
    const header = parsed.header
    const events = parsed.events
    const id = header.id
    if (opts.only.length > 0 && !opts.only.includes(id)) continue
    if (opts.limit > 0 && stats.imported + stats.skipped >= opts.limit) break

    const cwd = header.cwd || process.cwd()
    const root = join(resolve(cwd), ".singularity", "store", "v1")

    if (opts.dryRun) {
      const ids = collectAttachmentIds(events)
      console.log("  would import " + id + ": " + events.length + " events, " + ids.size + " attachments")
      stats.imported += 1; stats.events += events.length; stats.attachments += ids.size
      continue
    }

    try {
      const existing = await bridge.call("stat", { root, sessionId: id })
      if (existing != null && !opts.force) { stats.skipped += 1; continue }

      // Migrate attachment bytes BEFORE touching the log, so a missing
      // object fails the session instead of half-writing it.
      const ids = collectAttachmentIds(events)
      const mapping = new Map()
      for (const oldId of ids) {
        const file = objectPath(attachmentsRoot, oldId)
        if (!existsSync(file)) throw new Error("attachment " + oldId + " missing at " + file)
        const bytes = readFileSync(file)
        const sha1 = createHash("sha1").update(bytes).digest("hex")
        const saved = await bridge.call("save-image", {
          dataBase64: bytes.toString("base64"),
          mediaType: mediaTypeOf(bytes),
          name: null,
        })
        if (saved.ref.attachmentId !== sha1) throw new Error("store returned an unexpected id")
        mapping.set(oldId, saved.ref.attachmentId)
      }

      // Rewrite the payloads so the log names the durable target ids.
      const rewritten = mapping.size === 0 ? events : events.map((e) => rewriteAttachmentIds(e, mapping))

      await bridge.call("create", {
        root,
        header: {
          version: header.version,
          id,
          createdAtSeconds: Math.floor((header.createdAt || 0) / 1000),
          cwd: header.cwd || null,
          parentSession: header.parentSession || null,
          isSeeded: header.isSeeded === true,
          origin: header.origin || null,
          delegationDepth: header.delegationDepth == null ? null : header.delegationDepth,
          agentPreset: header.agentPreset || null,
        },
        inheritedEventCount: 0,
      })
      if (rewritten.length > 0) {
        await bridge.call("append", { sessionId: id, events: rewritten })
        await bridge.call("flush", { sessionId: id })
      }
      await bridge.call("close", { sessionId: id, access: "write" })
      stats.imported += 1
      stats.events += rewritten.length
      stats.attachments += ids.size
      if (opts.verbose) console.log("  ok    " + id + ": " + rewritten.length + " events, " + ids.size + " attachments")
    } catch (e) {
      stats.failed += 1
      console.error("  FAIL  " + id + ": " + e.message)
    }
  }

  if (bridge) bridge.close()
  console.log("")
  console.log("imported : " + stats.imported + " sessions, " + stats.events + " events, " + stats.attachments + " attachment refs")
  console.log("skipped  : " + stats.skipped)
  console.log("failed   : " + stats.failed)
  process.exit(stats.failed === 0 ? 0 : 1)
}

main()/**
 * Decode EVERY zstd frame in a source log.
 *
 * The store writes one frame per append batch, so a long session is dozens of
 * frames. `zstdDecompressSync` returns only the first, which quietly turns a
 * 54k-event session into its 200-byte header; a stream drain returns all of
 * them concatenated, which is exactly the original JSONL byte stream.
 */
async function decompressAllFrames(buffer) {
  const stream = zlib.createZstdDecompress()
  const chunks = []
  stream.on("data", (c) => chunks.push(c))
  const done = new Promise((res, rej) => {
    stream.on("end", res)
    stream.on("error", rej)
  })
  stream.end(buffer)
  await done
  return Buffer.concat(chunks)
}

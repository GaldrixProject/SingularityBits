/**
 * dsh-session-persistence-ssb: the Cordis side of the Rust session-storage
 * backend (session_storage_backend).
 *
 * Two layers are joined here:
 *
 *   - The Rust `ssb-bridge` binary (session_storage_dsh/js/bin) owns the
 *     physical store: per-session directories holding an uncompressed
 *     `history.tar` of zstd-compressed jsonl segments, a per-session
 *     `index.sqlite3` (segment ranges + tar offsets + header meta), and a
 *     workspace-shared, SHA-256-deduplicated `attachment/data.tar`.
 *   - This module implements the abstract `SessionPersistence` service
 *     contract (create/open/flush/stat/list + per-session handles) and maps
 *     every Rust error onto the stable dsh error classes consumers branch on.
 *
 * Wire protocol: newline-delimited JSON over the bridge process's
 * stdin/stdout, one request -> one response, serialized per connection.
 * Rust owns durability and ordering; this file owns Cordis service plumbing,
 * validation (via the shared storage-contract helpers) and error mapping.
 *
 * @module dsh-session-persistence-ssb
 */

import { spawn } from 'node:child_process'
import { createInterface } from 'node:readline'
import { fileURLToPath } from 'node:url'
import { dirname, join, resolve } from 'node:path'

import z from '@deepseek-ai/schemastery'
import { Context, Service } from '@deepseek-ai/cordis'
import {
  SessionAlreadyExistsError,
  SessionAlreadyOwnedError,
  SessionFormatUnsupportedError,
  SessionHandleClosedError,
  SessionOwnershipLostError,
  SessionPersistence,
  SessionPersistenceCorruptionError,
  SessionPersistenceNotFoundError,
  SessionPersistenceRevision,
  SessionReadOnlyError,
  assertContiguous,
  assertStoredId,
  assertVersion,
  materializeAppendBatch,
  materializeCreateHeader,
  validateStoredEvents,
} from '@deepseek-ai/dsh-session-persistence'
import { KNOWN_SESSION_EVENT_TYPES, SessionLogOffset } from '@deepseek-ai/dsh-session'
import { AttachmentError, AttachmentStore } from '@deepseek-ai/dsh-attachment'

export const name = 'session-persistence-ssb'
export const inject = []

/** Root of this distribution, used to locate the Rust bridge binary. */
const HERE = dirname(fileURLToPath(import.meta.url))

/**
 * Plugin configuration.
 *
 * - root: an optional FIXED store root. Empty (the default) means **per
 *   workspace**: every session lands in `<session header cwd>/.singularity/store/v1`,
 *   and the set of workspaces is `<DSH_HOME>/storages/ssb-workspaces.json`.
 *   Set it only to pin every workspace into one store (single-project setups,
 *   tests); such sessions are then invisible to the per-workspace registry.
 * - binary: path to the Rust bridge executable. Defaults to the built
 *   workspace binary, then falls back to a PATH lookup of `ssb-bridge`.
 */
export const Config = z.object({
  root: z.string().default(''),
  binary: z.string().default(''),
  // Explicit workspace-registry path; empty uses the bridge's DSH_HOME lookup.
  manifest: z.string().default(''),
})

/** A store root: `<workspace>/.singularity/store/v1`. */
export function workspaceStoreRoot(workspace) {
  return join(resolve(workspace), '.singularity', 'store', 'v1')
}

/**
 * Resolve the request root for a session header.
 *
 * `fixed` (the configured `root`) wins when set; otherwise the header's cwd
 * decides, falling back to the process cwd for a header that carries none —
 * the same rule the bridge applies on `create`.
 *
 * @param {string | undefined} fixed
 * @param {Record<string, unknown> | undefined} header
 */
function rootForHeader(fixed, header) {
  if (fixed !== undefined && fixed !== '') return fixed
  const cwd = typeof header?.cwd === 'string' && header.cwd !== '' ? header.cwd : process.cwd()
  return workspaceStoreRoot(cwd)
}

/** Resolve the bridge binary: explicit config, built workspace target, then PATH. */
function resolveBinary(configured) {
  if (configured !== '') return resolve(configured)
  const built = resolve(HERE, '..', '..', '..', '..', 'target', 'release', 'ssb-bridge')
  return built
}

/**
 * One line-oriented JSON-RPC channel to the Rust bridge.
 *
 * Requests are strictly serialized: the Rust side keeps single-writer lease
 * state, so interleaving two in-flight mutations would make ownership races
 * indistinguishable from transport bugs.
 */
class BridgeChannel {
  /** @type {import('node:child_process').ChildProcessWithoutNullStreams | undefined} */
  #child
  /** @type {Map<number, {resolve: (v: unknown) => void, reject: (e: Error) => void}>} */
  #pending = new Map()
  #nextId = 1
  /** Serializes every request onto one at a time. */
  #tail = Promise.resolve()
  #closed = false
  /** @type {Error | undefined} */
  #failure
  /** Guards against a respawn storm inside one call. */
  #restarting = false

  /** Binary path, kept so the child can be respawned after a crash. */
  #binary

  constructor(binary) {
    this.#binary = binary
    this.#spawn()
  }

  /**
   * Start (or restart) the bridge child process.
   *
   * Factored out of the constructor because a crashed child must be
   * replaceable: the store lives on disk, so a fresh process can serve the same
   * root without losing anything that was flushed.
   */
  #spawn() {
    this.#child = spawn(this.#binary, ['--serve'], {
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { ...process.env },
    })
    const rl = createInterface({ input: this.#child.stdout, crlfDelay: Infinity })
    rl.on('line', (line) => {
      let msg
      try {
        msg = JSON.parse(line)
      } catch {
        // A non-JSON line is bridge diagnostics leaking onto stdout.
        return
      }
      const waiter = this.#pending.get(msg.id)
      if (waiter === undefined) return
      this.#pending.delete(msg.id)
      if (this.#pending.size === 0) this.#setLoopRef(false)
      if (msg.error !== undefined && msg.error !== null) waiter.reject(bridgeError(msg.error))
      else waiter.resolve(msg.result)
    })
    const fail = (error) => {
      if (this.#closed) return
      this.#closed = true
      this.#failure = error
      for (const [, waiter] of this.#pending) waiter.reject(error)
      this.#pending.clear()
      this.#setLoopRef(false)
    }
    this.#child.on('error', fail)
    this.#child.on('exit', (code) => fail(new Error(`ssb-bridge exited with code ${String(code)}`)))
    this.#child.stdin.on('error', fail)

    // The bridge is a service, not the owner of the host process: an IDLE
    // child must never keep the Node event loop alive, or a CLI run that
    // finished its turn would hang until an external timeout kills it. An
    // in-flight request, however, must keep it alive or Node exits mid-call
    // ("unsettled top-level await"). So the handle is ref'd while requests
    // are outstanding and unref'd when the last one settles.
    this.#setLoopRef(false)
  }

  /**
   * Keep the child (and its pipes) ref'd or unref'd relative to the event loop.
   * @param {boolean} ref
   */
  #setLoopRef(ref) {
    const fn = ref ? 'ref' : 'unref'
    this.#child?.[fn]?.()
    for (const stream of [this.#child?.stdin, this.#child?.stdout, this.#child?.stderr]) {
      stream?.[fn]?.()
    }
  }

  /**
   * Requests that are safe to replay after a bridge restart.
   *
   * Reads observe the store and change nothing, so retrying them once against a
   * fresh child is invisible to the caller. Writes are deliberately excluded:
   * an `append` whose response was lost may already be buffered in the old
   * process, and replaying it would duplicate events; `flush`/`close` replay
   * could release or keep a lease incorrectly. Those surface
   * `SessionOwnershipLostError` instead, which is exactly what the seam means.
   */
  static RETRYABLE = new Set(['read', 'stat', 'list', 'next-seq'])

  /**
   * Restart the child after an unexpected exit.
   * @returns {boolean} whether a usable child is available now.
   */
  #revive() {
    if (this.#restarting) return false
    this.#restarting = true
    try {
      this.#closed = false
      this.#failure = undefined
      this.#spawn()
      return true
    } catch {
      this.#closed = true
      return false
    } finally {
      this.#restarting = false
    }
  }

  call(method, params) {
    const retryable = BridgeChannel.RETRYABLE.has(method)
    if (this.#closed) {
      // Only an idempotent read may transparently respawn the bridge.
      if (retryable && this.#revive()) return this.#dispatch(method, params)
      return Promise.reject(this.#failure ?? new Error('ssb-bridge is closed'))
    }
    return this.#dispatch(method, params).catch((error) => {
      if (retryable && this.#closed && this.#revive()) return this.#dispatch(method, params)
      throw error
    })
  }

  /** Send one request on the current child. */
  #dispatch(method, params) {
    const run = () =>
      new Promise((resolvePromise, rejectPromise) => {
        if (this.#closed) {
          rejectPromise(this.#failure ?? new Error('ssb-bridge is closed'))
          return
        }
        const id = this.#nextId++
        this.#pending.set(id, { resolve: resolvePromise, reject: rejectPromise })
        // A request is outstanding, so the loop must stay up until it settles.
        this.#setLoopRef(true)
        const line = JSON.stringify({ id, method, params })
        this.#child.stdin.write(`${line}\n`, (error) => {
          if (error === null || error === undefined) return
          this.#pending.delete(id)
          rejectPromise(error)
        })
      })
    const result = this.#tail.then(run, run)
    // Keep the chain alive regardless of this request's outcome.
    this.#tail = result.then(
      () => undefined,
      () => undefined,
    )
    return result
  }

  close() {
    this.#closed = true
    this.#child?.stdin.end()
    this.#child?.kill()
  }
}

/**
 * Translate a Rust error envelope into the stable dsh error class.
 *
 * The Rust side reports a `kind` discriminant plus context; every branch
 * below mirrors one variant of `session_storage::errors::SessionError` or
 * `AttachmentError`. Unknown kinds stay distinguishable instead of being
 * flattened into a generic failure, so a consumer's catch can still branch.
 *
 * @param {{kind: string, sessionId?: string, operation?: string, location?: string, detail?: string}} error
 */
function bridgeError(error) {
  const sessionId = /** @type {any} */ (error.sessionId ?? '')
  switch (error.kind) {
    case 'not-found':
      return new SessionPersistenceNotFoundError(sessionId)
    case 'already-exists':
      return new SessionAlreadyExistsError(sessionId)
    case 'already-owned':
      return new SessionAlreadyOwnedError(sessionId)
    case 'read-only':
      return new SessionReadOnlyError(sessionId, error.operation ?? 'append')
    case 'handle-closed':
      return new SessionHandleClosedError(sessionId, error.operation ?? 'operation')
    case 'ownership-lost':
      return new SessionOwnershipLostError(sessionId)
    case 'corruption':
      return new SessionPersistenceCorruptionError(
        `${error.location ?? 'storage'}: ${error.detail ?? 'stored log is corrupt'}`,
      )
    case 'format-unsupported':
      return new SessionFormatUnsupportedError(error.detail ?? 'stored log is not readable by this build')
    case 'aggregate': {
      const failures = Array.isArray(error.failures) ? error.failures.map(bridgeError) : []
      return new AggregateError(failures, 'session flush failed for one or more sessions')
    }
    default:
      return new Error(`ssb-bridge: ${error.detail ?? error.kind}`)
  }
}

/**
 * The stored-header wire shape.
 *
 * dsh uses `createdAt` in epoch MILLISECONDS and camelCase keys; the Rust
 * core stores unix SECONDS with snake_case fields. The conversion is
 * centralized here so no other module has to remember which side is which.
 */
export function headerToWire(header) {
  return {
    version: header.version,
    id: header.id,
    createdAtSeconds: Math.floor(header.createdAt / 1000),
    createdAtMs: header.createdAt,
    cwd: header.cwd ?? null,
    parentSession: header.parentSession ?? null,
    isSeeded: header.isSeeded === true,
    origin: header.origin ?? null,
    delegationDepth: header.delegationDepth ?? null,
    agentPreset: header.agentPreset ?? null,
  }
}

/** Inverse of {@link headerToWire}. */
export function headerFromWire(wire) {
  /** @type {Record<string, unknown>} */
  const header = {
    version: wire.version,
    id: wire.id,
    createdAt: wire.createdAtMs,
    isSeeded: wire.isSeeded === true,
  }
  if (wire.cwd !== null && wire.cwd !== undefined) header.cwd = wire.cwd
  if (wire.parentSession !== null && wire.parentSession !== undefined) header.parentSession = wire.parentSession
  if (wire.origin !== null && wire.origin !== undefined) header.origin = wire.origin
  if (wire.delegationDepth !== null && wire.delegationDepth !== undefined) header.delegationDepth = wire.delegationDepth
  if (wire.agentPreset !== null && wire.agentPreset !== undefined) header.agentPreset = wire.agentPreset
  return header
}

/** One open channel onto a stored session, mirroring `SessionHandle`. */
export class SsbSessionHandle {
  /** @type {BridgeChannel} */
  channel
  /** @type {string} */
  id
  /** @type {Record<string, unknown>} */
  header
  /** @type {'read' | 'write'} */
  access
  /**
   * Bridge-side identity of THIS open.
   *
   * Keying handles by session id alone would make two readers of one session
   * displace each other; the bridge allocates a unique key per open and this
   * value routes every later request back to exactly this handle.
   *
   * @type {string}
   */
  handleId
  /** @type {boolean} */
  closed = false

  /**
   * Plain properties rather than private fields: a handle is returned through
   * the Cordis service proxy, and `#field` access is not forwarded across it.
   *
   * @param {BridgeChannel} channel
   * @param {string} id
   * @param {Record<string, unknown>} header
   * @param {'read' | 'write'} access
   * @param {string} [handleId]
   */
  constructor(channel, id, header, access, handleId = id) {
    this.channel = channel
    this.id = id
    this.header = header
    this.access = access
    this.handleId = handleId
  }

  /**
   * Accept one live event published on `session/event`.
   *
   * The seam lets a backend buffer behind `append`; this one forwards the
   * event straight to the bridge, which appends to the in-memory pending
   * buffer of the write lease. A failure is reported to the caller-supplied
   * handler instead of thrown, because the publisher cannot act on it.
   *
   * @param {{type: string, seq: number, time: number, data: unknown, surfaceOp?: string, sourceEventSeqs?: number[], ignorable?: true}} event
   * @param {(error: Error) => void} onError
   */
  enqueueLive(event, onError) {
    if (this.closed || this.access !== 'write') return
    this.channel
      .call('append', { sessionId: this.id, handleId: this.handleId, events: [event] })
      .catch((error) => onError(error instanceof Error ? error : new Error(String(error))))
  }

  /** Fork-inherited prefix length; this backend does not persist seeds separately. */
  get inheritedEventCount() {
    return SessionLogOffset(0)
  }

  assertOpen(operation) {
    if (this.closed) throw new SessionHandleClosedError(this.id, operation)
  }

  async read(offset = 0, length = Number.MAX_SAFE_INTEGER, options) {
    this.assertOpen('read')
    if (!Number.isSafeInteger(offset) || offset < 0) {
      throw new TypeError(`read offset must be a non-negative safe integer, got ${String(offset)}`)
    }
    if (!Number.isSafeInteger(length) || length < 0) {
      throw new TypeError(`read length must be a non-negative safe integer, got ${String(length)}`)
    }
    options?.signal?.throwIfAborted()
    const limit = length === Number.MAX_SAFE_INTEGER ? null : length
    const result = await this.channel.call('read', {
      sessionId: this.id,
      handleId: this.handleId,
      offset,
      length: limit,
    })
    const events = result.events
    // Fail-closed vocabulary check shared with every other backend: a stored
    // event this build cannot interpret refuses rather than being dropped.
    validateStoredEvents(this.header, events, undefined)
    return { eventState: 'detached', events }
  }

  async append(events, options) {
    this.assertOpen('append')
    if (this.access !== 'write') throw new SessionReadOnlyError(this.id, 'append')
    options?.signal?.throwIfAborted()
    // Validate contiguity against the next-seq the bridge reports, so a gap in
    // a plugin-produced batch fails before anything is buffered.
    const batch = materializeAppendBatch(events)
    const cursor = await this.channel.call('next-seq', { sessionId: this.id })
    assertContiguous(this.id, batch, cursor.nextSeq)
    await this.channel.call('append', { sessionId: this.id, handleId: this.handleId, events: batch })
  }

  async flush(options) {
    this.assertOpen('flush')
    if (this.access !== 'write') throw new SessionReadOnlyError(this.id, 'flush')
    options?.signal?.throwIfAborted()
    await this.channel.call('flush', { sessionId: this.id, handleId: this.handleId })
  }

  /**
   * Release this handle.
   *
   * Closing a write handle drains its pending events first (the bridge's close
   * flushes the lease, then drops it), and the owning service stops routing
   * live events to it. Idempotent: a second close is a no-op, so a lifecycle
   * listener and an explicit close can both run.
   *
   * @param {(() => void) | undefined} [onClosed] service hook to stop routing.
   */
  async close(onClosed) {
    if (this.closed) return
    this.closed = true
    try {
      await this.channel.call('close', { sessionId: this.id, handleId: this.handleId, access: this.access })
    } finally {
      onClosed?.()
    }
  }

  async [Symbol.asyncDispose]() {
    await this.close()
  }
}

/**
 * The session-persistence service backed by the Rust store.
 *
 * `create` takes write ownership; `open('write')` claims the single-writer
 * lease and a second claim raises `SessionAlreadyOwnedError`. Appends buffer
 * in the bridge; `flush` is the durability barrier that writes new immutable
 * segments and commits the sqlite index.
 */
export class SsbSessionPersistence extends SessionPersistence {
  /**
   * Cordis wraps a `Service` instance for tracing, so private `#fields` are
   * not reachable through the registered proxy. Plain properties stay visible
   * on the object Cordis actually hands to consumers.
   *
   * @type {BridgeChannel}
   */
  channel
  /**
   * A fixed root that overrides per-workspace routing (`''` = per workspace).
   * @type {string}
   */
  root
  /**
   * Process-local `sessionId -> store root`, filled by create/open/stat/list
   * and consulted first, so open/stat never scan for an id this process has
   * already seen. A miss falls through to the bridge, which scans every
   * registry root.
   *
   * @type {Map<string, string>}
   */
  sessionRoots = new Map()

  /**
   * Open write handles by session id. Live `session/event` routing delivers to
   * these, exactly as the seam requires: a backend routes published sessions'
   * events by id and buffers them until its own durability barrier.
   *
   * @type {Map<string, SsbSessionHandle>}
   */
  writers = new Map()

  /**
   * @param {Context} ctx
   * @param {{root: string, binary: string}} config
   * @param {{channel: BridgeChannel, root: string}} [deps] pre-built shared bridge
   */
  constructor(ctx, config, deps) {
    super(ctx)
    this.root = deps?.root ?? (config.root === '' ? '' : resolve(config.root))
    this.manifest = config.manifest === '' ? '' : resolve(config.manifest)
    this.channel = deps?.channel ?? new BridgeChannel(resolveBinary(config.binary))
    this.installLiveRouting(ctx)
  }

  /**
   * The store root that serves `id`: the route cache, then the fixed root.
   * `undefined` means "unknown — let the bridge resolve it".
   *
   * @param {string} id
   */
  routeFor(id) {
    const routed = this.sessionRoots.get(id)
    if (routed !== undefined) return routed
    return this.root === '' ? undefined : this.root
  }

  /**
   * Root params for one request: `root` when known, else the fixed root (or
   * nothing at all, which asks the bridge to route by session id).
   *
   * @param {string} id
   */
  rootParams(id) {
    const root = this.routeFor(id)
    return root === undefined ? {} : { root }
  }

  /**
   * Resolve a session id to its root through the bridge's registry.
   *
   * `stat` already searches every registered workspace and remembers the hit
   * on the Rust side, so the follow-up `open` only needs the id.
   *
   * @param {string} id
   */
  async resolveRoot(id) {
    // `locate` searches only the roots the bridge knows about. An explicit
    // manifest must travel with the query: without it a session that lives in
    // a registered-but-never-opened workspace looks absent.
    const located = await this.channel.call(
      'locate',
      this.manifest === '' ? { sessionId: id } : { sessionId: id, manifest: this.manifest },
    )
    const root = typeof located?.root === 'string' ? located.root : undefined
    if (root !== undefined) this.sessionRoots.set(id, root)
    return root
  }

  /**
   * Subscribe this backend to the session lifecycle.
   *
   * A persistence backend is not passive: the agent publishes events through
   * `session/event`, and only a backend that listens turns them into stored
   * records. Without these listeners a session materializes with its header
   * and an empty log.
   *
   * @param {Context} ctx
   */
  /**
   * Register a write handle for live routing and give it a close hook so it
   * unregisters itself. The hook is injected as the handle's close callback.
   *
   * @param {string} id
   * @param {SsbSessionHandle} handle
   */
  trackWriter(id, handle) {
    this.writers.set(id, handle)
    const originalClose = handle.close.bind(handle)
    handle.close = () =>
      originalClose(() => {
        if (this.writers.get(id) === handle) this.writers.delete(id)
      })
  }

  installLiveRouting(ctx) {
    ctx.effect(() => {
      const stopEvent = ctx.on('session/event', (session, event) => {
        const writer = this.writers.get(session.id)
        if (writer === undefined) return
        writer.enqueueLive(event, (error) => {
          ctx.logger?.warn?.(
            `session-persistence-ssb: background write for session "${session.id}" failed: ${String(error)}`,
          )
        })
      })
      const stopFlush = ctx.on('session/flush', async (session) => {
        const writer = this.writers.get(session.id)
        if (writer === undefined) return undefined
        await writer.flush()
      })
      const stopDisposed = ctx.on('session/disposed', (session) => {
        const writer = this.writers.get(session.id)
        if (writer === undefined) return
        writer.close().catch((error) => {
          ctx.logger?.warn?.(
            `session-persistence: final drain for session "${session.id}" failed: ${String(error)}`,
          )
        })
      })
      return () => {
        stopEvent()
        stopFlush()
        stopDisposed()
        for (const writer of [...this.writers.values()]) writer.close().catch(() => {})
        this.channel.close()
      }
    })
  }

  /**
   * Create a session in the store root of its own workspace.
   *
   * The bridge derives the root from `header.cwd` (process cwd when absent),
   * registers that workspace in the manifest and creates the session there,
   * so one call both persists and makes the workspace discoverable.
   */
  async create(header, options) {
    options?.signal?.throwIfAborted()
    const materialized = materializeCreateHeader(header)
    assertVersion(materialized, undefined)
    const root = rootForHeader(this.root, materialized)
    const stored = await this.channel.call('create', {
      root: this.root === '' ? undefined : root,
      header: headerToWire(materialized),
      inheritedEventCount: options?.inheritedEventCount ?? 0,
    })
    // The bridge answers with the root it actually used (canonical path).
    const used = typeof stored.root === 'string' ? stored.root : root
    this.sessionRoots.set(materialized.id, used)
    const created = new SsbSessionHandle(
      this.channel,
      materialized.id,
      headerFromWire(stored.header),
      'write',
      stored.handleId,
    )
    this.trackWriter(materialized.id, created)
    return created
  }

  /**
   * Open a stored session whose workspace is not supplied by the seam.
   *
   * Resolution order: the process-local route cache, then the bridge, which
   * scans every registered workspace's `session/` directory for the id (and
   * remembers the hit). No cwd is ever guessed from the process.
   */
  async open(id, access, options) {
    options?.signal?.throwIfAborted()
    const root = this.routeFor(id)
    if (root === undefined) await this.resolveRoot(id)
    const stored = await this.channel.call('open', {
      ...this.rootParams(id),
      sessionId: id,
      access,
    })
    const header = headerFromWire(stored.header)
    assertStoredId(id, header)
    assertVersion(header, undefined)
    const opened = new SsbSessionHandle(this.channel, id, header, access, stored.handleId)
    if (access === 'write') this.trackWriter(id, opened)
    return opened
  }

  async flush() {
    await this.channel.call('flush-all', {})
  }

  async stat(id, options) {
    options?.signal?.throwIfAborted()
    const stored = await this.channel.call('stat', { ...this.rootParams(id), sessionId: id })
    if (stored === null || stored === undefined) return undefined
    const header = headerFromWire(stored.header)
    assertStoredId(id, header)
    assertVersion(header, undefined)
    return {
      header,
      formatStatus: stored.formatStatus ?? 'current',
      revision: SessionPersistenceRevision(/** @type {any} */ (String(stored.revision))),
      eventCount: stored.eventCount ?? undefined,
      sizeBytes: stored.sizeBytes ?? undefined,
    }
  }

  /**
   * Every stored session of every registered workspace.
   *
   * The bridge walks the manifest, prunes workspaces whose store root has
   * disappeared, and returns each session's header (with its `cwd`), which
   * lets the caller group sessions by workspace without knowing the roots.
   */
  async list(options) {
    options?.signal?.throwIfAborted()
    const rows = await this.channel.call(
      'list',
      this.root === ''
        ? this.manifest === ''
          ? {}
          : { manifest: this.manifest }
        : { root: this.root },
    )
    return rows.map((stored) => ({
      header: headerFromWire(stored.header),
      formatStatus: stored.formatStatus ?? 'current',
      revision: SessionPersistenceRevision(/** @type {any} */ (String(stored.revision))),
      eventCount: stored.eventCount ?? undefined,
      sizeBytes: stored.sizeBytes ?? undefined,
    }))
  }

  /**
   * Register a workspace so its sessions are listed even before any session
   * exists in it (the "add this folder" hook of a per-workspace store).
   *
   * @param {string} workspace absolute path of the workspace directory
   * @returns {Promise<{workspace: string, store: string, added: boolean}>}
   */
  async registerWorkspace(workspace) {
    return await this.channel.call('register-ws', { workspace: resolve(workspace) })
  }

  /** The registered workspaces, with their store roots. */
  async workspaces() {
    return await this.channel.call('workspaces', {})
  }

  /** The store root that owns `id`, or `undefined` when no workspace holds it. */
  async locate(id) {
    const located = await this.channel.call('locate', { sessionId: id })
    if (located === null || located === undefined) return undefined
    if (typeof located.root === 'string') this.sessionRoots.set(id, located.root)
    return located.root
  }

  async [Symbol.asyncDispose]() {
    this.channel.close()
  }
}


/**
 * Image storage backed by the same Rust store, registered as `ctx.attachments`.
 *
 * This is the other half of the multimodal path. The session log carries only
 * serializable `ImageAttachmentRef` values; the bytes live in the shared,
 * SHA-256-content-addressed `attachment/data.tar`. Identical uploads therefore
 * occupy one tar entry no matter how many sessions or display names reference
 * them, and `readImage` re-verifies the hash so a damaged object refuses
 * instead of silently decoding to different pixels.
 *
 * Normalization is deliberately not performed here: the stored object is the
 * exact submitted bytes, which keeps the reference honest about what a user
 * actually attached.
 */
export class SsbAttachmentStore extends AttachmentStore {
  /**
   * Deployment image policy. The Rust side re-checks dimensions from the
   * encoded header, so these limits are the same shape the shipped local
   * backend advertises.
   */
  imageLimits = {
    maxImageBytes: 20 * 1024 * 1024,
    maxImagesPerMessage: 10,
    maxMessageImageBytes: 40 * 1024 * 1024,
    maxImagePixels: 40_000_000,
    maxImageDimension: 16_384,
    mediaTypes: ['image/png', 'image/jpeg', 'image/webp', 'image/gif'],
  }

  /**
   * @param {Context} ctx
   * @param {{channel: BridgeChannel, root?: string}} deps
   */
  constructor(ctx, deps) {
    super(ctx)
    this.channel = deps.channel
    this.root = deps.root ?? ''
    this.roots = deps.roots
  }

  /**
   * Validate one image without persisting it.
   *
   * The store performs its own decoding when it saves, so this checks the
   * cheap invariants early: a recognized media type and a non-empty body
   * within the byte budget.
   *
   * @param {{data: string, mediaType: string, name?: string}} input
   */
  async validateImage(input) {
    if (!this.imageLimits.mediaTypes.includes(input.mediaType)) {
      throw new AttachmentError(
        `unsupported image media type "${input.mediaType}"`,
        'UNSUPPORTED_MEDIA_TYPE',
      )
    }
    const bytes = Buffer.from(input.data, 'base64')
    if (bytes.length === 0) throw new AttachmentError('image is empty', 'INVALID_IMAGE')
    if (bytes.length > this.imageLimits.maxImageBytes) {
      throw new AttachmentError('image exceeds the per-image byte limit', 'IMAGE_TOO_LARGE')
    }
  }

  /**
   * Durably store one image and return its content-addressed reference.
   *
   * @param {{data: string, mediaType: string, name?: string}} input
   */
  async saveImage(input) {
    await this.validateImage(input)
    // Attachments belong to a WORKSPACE: the archive lives at
    // `<root>/attachment/data.tar` beside the sessions that reference it,
    // deduplicated by sha256 within that workspace.
    const root = await this.rootFor(input.sessionId)
    const result = await this.channel.call('save-image', {
      dataBase64: input.data,
      mediaType: input.mediaType,
      name: input.name ?? null,
      ...(root === '' ? {} : { root }),
    })
    return result.ref
  }

  /**
   * Read one image back and verify its bytes against the reference hash.
   *
   * @param {Record<string, unknown>} ref
   * @param {AbortSignal} [signal]
   */
  async readImage(ref, signal) {
    signal?.throwIfAborted()
    const root = await this.rootFor(ref.sessionId)
    const result = await this.channel.call('read-image', {
      ...(root === '' ? {} : { root }),
      attachmentId: ref.attachmentId,
      mediaType: ref.mediaType,
      bytes: ref.bytes ?? 0,
      width: ref.width ?? 0,
      height: ref.height ?? 0,
      name: ref.name ?? null,
    })
    return { bytes: Buffer.from(result.dataBase64, 'base64'), ref: result.ref }
  }

  /**
   * The workspace store root that owns an attachment operation.
   *
   * @param {string | undefined} sessionId
   */
  async rootFor(sessionId) {
    if (this.root !== '') return this.root
    if (this.roots === undefined) return ''
    const resolved = sessionId === undefined ? undefined : await this.roots(sessionId)
    return resolved ?? ''
  }

  /** Bytes live inside the tar, so there is no per-object host path. */
  imageHostPath() {
    return undefined
  }

  /** Generic files are not stored by this bridge yet. */
  fileHostPath() {
    return undefined
  }

  /**
   * The model-request projection.
   *
   * The stored object is already the submitted bytes, so the request version
   * is a pass-through: no re-encode means no chance of the model seeing
   * something the log does not describe.
   *
   * @param {Record<string, unknown>} ref
   */
  async readImageRequest(ref, _target, signal) {
    const stored = await this.readImage(ref, signal)
    return { bytes: stored.bytes, ref: stored.ref }
  }
}
/**
 * Mount the backend as `ctx.sessionPersistence` for this plugin's scope.
 *
 * The service registers itself from its constructor (`super(ctx)` ->
 * `ctx.reflect.provide('sessionPersistence', ...)`), so the child plugin must
 * NOT inject `sessionPersistence` — that would make the service depend on
 * the registration it is performing and it would never activate.
 */
export function apply(ctx, config) {
  // ONE bridge process serves both seams and every workspace: session roots
  // and the shared attachment archive are all handled inside it, so they must
  // not race each other through separate processes. The channel is also one
  // route cache, so a session created in workspace A is found again without
  // the caller ever naming A.
  /** @type {{ channel: BridgeChannel, root: string } | undefined} */
  let shared
  /**
   * The persistence service, once it exists.
   *
   * Attachment operations run inside the same workspace as the session that
   * owns them, so the attachment store asks the persistence layer for that
   * session's root instead of keeping a second copy of the routing.
   *
   * @type {SsbSessionPersistence | undefined}
   */
  let persistence
  const deps = () => {
    if (shared === undefined) {
      shared = {
        channel: new BridgeChannel(resolveBinary(config.binary)),
        root: config.root === '' ? '' : resolve(config.root),
      }
    }
    return shared
  }
  /** @param {string} sessionId */
  const roots = async (sessionId) => {
    if (persistence === undefined) return undefined
    try {
      return await persistence.resolveRoot(sessionId)
    } catch {
      // An unknown or unreadable session cannot own attachment bytes; the
      // caller degrades to the deployment-wide store rather than failing the
      // whole operation.
      return undefined
    }
  }
  const attachmentDeps = () => ({ ...deps(), roots })

  ctx.plugin({
    name: 'session-persistence-ssb-service',
    apply(serviceCtx) {
      persistence = new SsbSessionPersistence(serviceCtx, config, deps())
    },
  })

  ctx.plugin({
    name: 'attachment-ssb-service',
    apply(serviceCtx) {
      new SsbAttachmentStore(serviceCtx, attachmentDeps())
    },
  })
}

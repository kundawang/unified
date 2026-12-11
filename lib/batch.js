/**
 * Position-preserving, resumable batch processing for {@link Processor}.
 *
 * Every document is driven through the exact same parse → run → stringify
 * phases as {@link Processor#process} / {@link Processor#processSync}. The
 * batch layer never serializes a tree and parses it back, never JSON-clones
 * a node on the hot path and never rebuilds nodes, so source positions
 * (`position.start` / `position.end` offsets, lines and columns) are the very
 * objects produced by the configured parser.
 *
 * Durability is document-granular: after a document is fully processed its
 * result is appended to an append-only `journal.jsonl` and the in-memory
 * verified prefix is advanced. A cancellation, a plugin error or a hard
 * process exit therefore leaves a complete, ordered prefix that a new
 * transaction can resume from. Each retry runs a fresh pipeline execution
 * (`trough` creates a new chain state per `run`), so a failed handler’s
 * partial execution state is never reused.
 *
 * @import {Processor} from './index.js'
 * @import {Node} from 'unist'
 */

import {createHash} from 'node:crypto'
import {
  closeSync,
  existsSync,
  mkdirSync,
  openSync,
  readFileSync,
  renameSync,
  truncateSync,
  unlinkSync,
  writeFileSync,
  writeSync
} from 'node:fs'
import path from 'node:path'
import process from 'node:process'
import {VFile} from 'vfile'

/**
 * Journal / state format version. Bump when the on-disk envelope changes.
 */
export const BATCH_FORMAT_VERSION = 1

const JOURNAL_FILE = 'journal.jsonl'
const STATE_FILE = 'state.json'
const STATE_TMP_PREFIX = '.state-'
const STATE_FLUSH_EVERY = 64

/**
 * Fatal error raised when a checkpoint directory belongs to a different
 * plan (different document ids/contents or processor configuration).
 */
export class BatchPlanMismatchError extends Error {
  /**
   * @param {string} message
   */
  constructor(message) {
    super(message)
    this.name = 'BatchPlanMismatchError'
  }
}

/**
 * Raised (only when `throwOnError` is enabled) when a document fails and
 * `onError` is `'stop'`. The checkpoint prefix is still valid and the batch
 * can be resumed.
 */
export class BatchProcessingError extends Error {
  /**
   * @param {Error} cause
   * @param {number} index
   * @param {string} id
   */
  constructor(cause, index, id) {
    super(
      'Batch processing failed at document ' +
        index +
        ' (`' +
        id +
        '`): ' +
        cause.message
    )
    this.name = 'BatchProcessingError'
    this.cause = cause
    this.index = index
    this.id = id
  }
}

/**
 * Raised when a batch is canceled and `throwOnCancel` is enabled.
 */
export class BatchCanceledError extends Error {
  /**
   * @param {number} processed
   * @param {number} total
   */
  constructor(processed, total) {
    super('Batch canceled after ' + processed + ' of ' + total + ' documents')
    this.name = 'BatchCanceledError'
    this.processed = processed
    this.total = total
  }
}

/**
 * A single normalized batch document.
 *
 * @typedef {Object} NormalizedDocument
 * @property {number} index        Original position in the plan.
 * @property {string} id           Stable identifier (map key, descriptor id or index).
 * @property {unknown} source      Value accepted by `process` / `processSync`.
 * @property {string} hash         Content fingerprint.
 */

/**
 * One ordered result entry.
 *
 * @typedef {Object} BatchResultEntry
 * @property {number} index
 * @property {string} id
 * @property {boolean} ok
 * @property {boolean} resumed     Restored from the checkpoint instead of processed now.
 * @property {string | Uint8Array | undefined} [value]
 *   Compiled value (`file.value`) when the compiler returns text/binary.
 * @property {unknown} [result]    Non-value compiler result (`file.result`).
 * @property {Node | undefined} [tree]
 *   Transformed tree with positions (present for live items and when
 *   `includeTrees`/`persistTrees` is used).
 * @property {VFile | undefined} [file]
 *   The processed VFile (only when `includeFiles` is enabled).
 * @property {{name: string, message: string} | undefined} [error]
 * @property {number | undefined} [durationMs]
 */

/**
 * Summary of one failed document.
 *
 * @typedef {Object} BatchFailure
 * @property {number} index
 * @property {string} id
 * @property {string} name
 * @property {string} message
 */

/**
 * Progress event handed to `onProgress`.
 *
 * @typedef {Object} BatchProgress
 * @property {string} batchId
 * @property {number} total
 * @property {number} index       Index of the document just handled.
 * @property {string} id
 * @property {number} succeeded
 * @property {number} failed
 * @property {number} skipped      Restored from the checkpoint in this run.
 * @property {string} status      Current run status (`running` until terminal).
 */

/**
 * Accepted batch input: a single document value, an array of documents, an
 * id → document map, or a sync/async iterable of documents.
 *
 * @typedef {string | Uint8Array | VFile | BatchDocumentDescriptor | Array<string | Uint8Array | VFile | BatchDocumentDescriptor> | Record<string, string | Uint8Array | VFile | BatchDocumentDescriptor> | Iterable<string | Uint8Array | VFile | BatchDocumentDescriptor> | AsyncIterable<string | Uint8Array | VFile | BatchDocumentDescriptor>} BatchInput
 */

/**
 * Descriptor form for one document in an array.
 *
 * @typedef {Object} BatchDocumentDescriptor
 * @property {string} [id]
 * @property {string} [name]
 * @property {string} [path]
 * @property {string | Uint8Array | VFile} [input]
 * @property {string | Uint8Array | VFile} [content]
 * @property {string | Uint8Array | VFile} [text]
 * @property {string | Uint8Array | VFile} [document]
 * @property {string | Uint8Array | VFile} [value]
 * @property {string | Uint8Array | VFile} [file]
 */

/**
 * Options for a batch run / transaction.
 *
 * @typedef {Object} BatchOptions
 * @property {AbortSignal | undefined} [signal]
 *   AbortSignal used for cooperative cancellation between documents.
 * @property {string | undefined} [checkpointDir]
 *   Directory for `journal.jsonl` / `state.json`. When omitted the batch is
 *   in-memory only and cannot be resumed in a new process.
 * @property {((progress: BatchProgress) => void) | undefined} [onProgress]
 * @property {((item: BatchResultEntry) => void) | undefined} [onItem]
 *   Called for every handled document with the full live item (including
 *   `tree` and `file`); restored items carry `resumed: true`.
 * @property {((error: Error, meta: {index: number, id: string}) => void) | undefined} [onErrorItem]
 * @property {'stop' | 'continue' | undefined} [onError]
 *   `'stop'` (default) halts at the first failing document and keeps the
 *   verified prefix; `'continue'` records the error and processes the rest.
 * @property {boolean | undefined} [includeTrees]
 *   Attach the position-bearing transformed tree to report entries
 *   (default: `false`; `onItem` always receives the tree).
 * @property {boolean | undefined} [includeFiles]
 *   Attach the processed VFile to report entries (default: `false`).
 * @property {boolean | undefined} [persistTrees]
 *   Persist the transformed tree as JSON in the journal so a restarted run
 *   can restore position-complete trees (default: `false`).
 * @property {boolean | undefined} [retainResults]
 *   Keep compiled `value`/`result` on report entries (default: `true`).
 *   Set to `false` for bounded-memory streaming when consuming via
 *   `onItem`.
 * @property {string | undefined} [batchId]
 * @property {string | undefined} [configFingerprint]
 *   Override the automatic processor-configuration fingerprint.
 * @property {boolean | undefined} [reset]
 *   Delete an existing checkpoint before running (a fresh plan).
 * @property {boolean | undefined} [throwOnError]
 *   Reject/throw `BatchProcessingError` after checkpointing a failure.
 * @property {boolean | undefined} [throwOnCancel]
 *   Throw `BatchCanceledError` when the run is canceled.
 */

/**
 * The resolved batch report.
 *
 * @typedef {Object} BatchReport
 * @property {1} version
 * @property {string} batchId
 * @property {'completed' | 'completed-with-errors' | 'canceled' | 'failed'} status
 * @property {number} total
 * @property {Array<string>} order
 * @property {number} succeeded
 * @property {number} failed
 * @property {number} processed   Documents newly processed in this execution.
 * @property {number} skipped     Documents restored from the checkpoint.
 * @property {number} cursor      First index not covered by the verified prefix.
 * @property {Array<BatchResultEntry>} results
 *   Entries in plan order (the verified prefix for canceled/failed runs).
 * @property {Map<string, BatchResultEntry>} byId
 * @property {Array<BatchFailure>} errors
 * @property {string | undefined} checkpointDir
 * @property {boolean} resumed
 * @property {number} durationMs
 * @property {Error | undefined} fatalError
 */

/**
 * Whether `value` looks like a `VFile` (same duck test as unified core).
 *
 * @param {unknown} value
 * @returns {value is VFile}
 */
function looksLikeAVFile(value) {
  return Boolean(
    value &&
    typeof value === 'object' &&
    'message' in value &&
    'messages' in value
  )
}

/**
 * Whether a compiler result is directly assignable to `file.value`.
 *
 * @param {unknown} value
 * @returns {value is string | Uint8Array}
 */
function looksLikeAValue(value) {
  return typeof value === 'string' || isUint8Array(value)
}

/**
 * @param {unknown} value
 * @returns {value is Uint8Array}
 */
function isUint8Array(value) {
  return Boolean(
    value &&
    typeof value === 'object' &&
    'byteLength' in value &&
    'byteOffset' in value
  )
}

/**
 * Mirror of unified's private `vfile()` helper: reuse a VFile-like input,
 * otherwise wrap the source in a fresh `VFile`.
 *
 * @param {unknown} source
 * @returns {VFile}
 */
function toVFile(source) {
  return looksLikeAVFile(source)
    ? /** @type {VFile} */ (source)
    : new VFile(/** @type {any} */ (source))
}

/**
 * @param {Function} sourceFunction
 * @returns {string}
 */
function functionSource(sourceFunction) {
  try {
    return Function.prototype.toString.call(sourceFunction)
  } catch {
    return ''
  }
}

/**
 * Deterministic canonical rendering used for plan fingerprints. Unlike
 * `JSON.stringify` it handles `RegExp`, functions, `Date`, typed arrays and
 * sorts object keys, so option changes that JSON would silently drop still
 * change the fingerprint.
 *
 * @param {unknown} value
 * @param {WeakMap<object, boolean>} [seen]
 * @returns {string}
 */
function canonical(value, seen) {
  const references = seen || new WeakMap()
  return canonicalPart(value, references)
}

/**
 * @param {unknown} value
 * @param {WeakMap<object, boolean>} seen
 * @returns {string}
 */
function canonicalPart(value, seen) {
  if (value === null) {
    return 'null'
  }

  const type = typeof value

  if (type === 'string') {
    return JSON.stringify(value)
  }

  if (type === 'number') {
    return Number.isFinite(/** @type {number} */ (value))
      ? String(value)
      : 'null'
  }

  if (type === 'boolean') {
    return value ? 'true' : 'false'
  }

  if (type === 'undefined') {
    return '"__undefined__"'
  }

  if (type === 'bigint') {
    return '"__bigint:' + /** @type {bigint} */ (value).toString() + '"'
  }

  if (type === 'symbol') {
    return '"__symbol:' + String(value) + '"'
  }

  if (type === 'function') {
    const function_ = /** @type {Function} */ (value)
    return (
      '{"@fn":' +
      JSON.stringify(function_.name || '') +
      ',"@src":' +
      JSON.stringify(functionSource(function_)) +
      '}'
    )
  }

  const object = /** @type {object} */ (value)

  if (value instanceof RegExp) {
    return (
      '{"@re":' +
      JSON.stringify(value.source) +
      ',"@flags":' +
      JSON.stringify(value.flags) +
      '}'
    )
  }

  if (value instanceof Date) {
    return '{"@date":' + JSON.stringify(value.toISOString()) + '}'
  }

  if (value instanceof Uint8Array) {
    return (
      '{"@u8":' + JSON.stringify(Buffer.from(value).toString('base64')) + '}'
    )
  }

  if (seen.has(object)) {
    return '"@circular"'
  }

  seen.set(object, true)

  if (Array.isArray(value)) {
    return '[' + value.map((item) => canonicalPart(item, seen)).join(',') + ']'
  }

  if (type === 'object') {
    const record = /** @type {Record<string, unknown>} */ (value)
    const keys = Object.keys(record).sort()
    return (
      '{' +
      keys
        .map(
          (key) => JSON.stringify(key) + ':' + canonicalPart(record[key], seen)
        )
        .join(',') +
      '}'
    )
  }

  return 'null'
}

/**
 * @param {string} text
 * @returns {string}
 */
function sha256(text) {
  return createHash('sha256').update(text, 'utf8').digest('hex')
}

/**
 * Fingerprint the configured processor: parser/compiler source, shared data
 * and every attacher with its options in registration (plugin) order.
 *
 * @param {Processor} processor
 * @returns {string}
 */
function fingerprintProcessor(processor) {
  const attachers = (processor.attachers || []).map((entry) => {
    const [plugin, ...options] = /** @type {Array<unknown>} */ (entry)
    return {
      plugin:
        typeof plugin === 'function'
          ? {
              name: plugin.name || '',
              source: functionSource(plugin),
              length: plugin.length
            }
          : String(plugin),
      options: canonical(options)
    }
  })

  return sha256(
    canonical({
      batchFormat: BATCH_FORMAT_VERSION,
      parser: processor.parser
        ? functionSource(processor.parser)
        : processor.Parser
          ? functionSource(processor.Parser)
          : null,
      compiler: processor.compiler
        ? functionSource(processor.compiler)
        : processor.Compiler
          ? functionSource(processor.Compiler)
          : null,
      namespace: processor.namespace || {},
      attachers
    })
  )
}

/**
 * Fingerprint the source of one document.
 *
 * @param {unknown} source
 * @returns {string}
 */
function hashSource(source) {
  if (typeof source === 'string') {
    return sha256('string:' + source)
  }

  if (source instanceof Uint8Array) {
    return createHash('sha256').update(source).digest('hex')
  }

  if (looksLikeAVFile(source)) {
    return hashSource(source.value)
  }

  return sha256(canonical(source))
}

const DOCUMENT_CONTENT_KEYS = [
  'input',
  'content',
  'text',
  'document',
  'value',
  'file'
]

/**
 * Id for a VFile-like document.
 *
 * @param {VFile} file
 * @returns {string}
 */
function vFileId(file) {
  return String(file.stem || file.basename || file.path || '')
}

/**
 * Normalize a string, binary or VFile entry.
 *
 * @param {string | Uint8Array | VFile} raw
 * @param {number} index
 * @param {string} [mapKey]
 * @returns {{id: string, source: unknown}}
 */
function normalizeAtomicEntry(raw, index, mapKey) {
  if (looksLikeAVFile(raw)) {
    return {id: String(mapKey || vFileId(raw) || index), source: raw}
  }

  return {id: mapKey || String(index), source: raw}
}

/**
 * Normalize a `{id | name | path, input | content | …}` descriptor.
 *
 * @param {Record<string, unknown>} descriptor
 * @param {number} index
 * @param {string} [mapKey]
 * @returns {{id: string, source: unknown}}
 */
function normalizeDescriptorEntry(descriptor, index, mapKey) {
  const contentKey = DOCUMENT_CONTENT_KEYS.find(
    (key) => key in descriptor && descriptor[key] !== undefined
  )
  const hasIdentity =
    'id' in descriptor || 'name' in descriptor || 'path' in descriptor

  if (contentKey || hasIdentity) {
    const source = contentKey ? descriptor[contentKey] : undefined
    const identity =
      (typeof descriptor.id === 'string' && descriptor.id) ||
      (typeof descriptor.name === 'string' && descriptor.name) ||
      (typeof descriptor.path === 'string' && descriptor.path) ||
      mapKey ||
      String(index)
    return {id: String(identity), source}
  }

  // Unknown plain object: pass it through and let the processor/VFile layer
  // validate it, keyed by map key or position.
  return {id: mapKey || String(index), source: descriptor}
}

/**
 * Normalize one raw entry (array element or map value) into `{id, source}`.
 *
 * @param {unknown} raw
 * @param {number} index
 * @param {string} [mapKey]
 * @returns {{id: string, source: unknown}}
 */
function normalizeEntry(raw, index, mapKey) {
  if (
    typeof raw === 'string' ||
    raw instanceof Uint8Array ||
    looksLikeAVFile(raw)
  ) {
    return normalizeAtomicEntry(
      /** @type {string | Uint8Array | VFile} */ (raw),
      index,
      mapKey
    )
  }

  if (raw === null || typeof raw !== 'object') {
    return {id: mapKey || String(index), source: raw}
  }

  if (Array.isArray(raw)) {
    // Support `[id, source]` tuples as well as `{name, input}` objects.
    if (raw.length === 2 && typeof raw[0] === 'string') {
      return {id: raw[0], source: raw[1]}
    }

    throw new TypeError(
      'Batch document arrays must contain strings, VFiles, descriptors or [id, source] tuples'
    )
  }

  return normalizeDescriptorEntry(
    /** @type {Record<string, unknown>} */ (raw),
    index,
    mapKey
  )
}

/**
 * Resolve a synchronous batch input (array, object map, string, VFile or
 * sync iterable) into indexed documents.
 *
 * @param {unknown} input
 * @returns {Array<NormalizedDocument>}
 */
export function collectDocuments(input) {
  /** @type {Array<NormalizedDocument>} */
  const documents = []

  /**
   * @param {unknown} raw
   * @param {string} [mapKey]
   * @returns {void}
   */
  function push(raw, mapKey) {
    const index = documents.length
    const {id, source} = normalizeEntry(raw, index, mapKey)
    documents.push({index, id, source, hash: hashSource(source)})
  }

  if (input === undefined || input === null) {
    push(undefined)
  } else if (
    typeof input === 'string' ||
    input instanceof Uint8Array ||
    looksLikeAVFile(input)
  ) {
    push(input)
  } else if (Array.isArray(input)) {
    for (const raw of input) {
      push(raw)
    }
  } else if (typeof input === 'object') {
    const iterable = /** @type {Iterable<unknown>} */ (input)
    if (typeof iterable[Symbol.iterator] === 'function') {
      for (const raw of iterable) {
        push(raw)
      }
    } else {
      for (const [key, raw] of Object.entries(
        /** @type {Record<string, unknown>} */ (input)
      )) {
        push(raw, key)
      }
    }
  } else {
    throw new TypeError(
      'Batch input must be an array, object map, iterable, string, Uint8Array or VFile'
    )
  }

  return documents
}

/**
 * Like {@link collectDocuments} but also accepts async iterables.
 *
 * @param {unknown} input
 * @returns {Promise<Array<NormalizedDocument>>}
 */
async function collectDocumentsAsync(input) {
  if (input !== null && typeof input === 'object') {
    const asyncIterable = /** @type {AsyncIterable<unknown>} */ (input)
    if (typeof asyncIterable[Symbol.asyncIterator] === 'function') {
      /** @type {Array<NormalizedDocument>} */
      const documents = []
      let index = 0
      for await (const raw of asyncIterable) {
        const {id, source} = normalizeEntry(raw, index)
        documents.push({index, id, source, hash: hashSource(source)})
        index++
      }

      return documents
    }
  }

  return collectDocuments(input)
}

/**
 * Eager plan: the full ordered document list is known up front (arrays,
 * object maps, strings, VFiles).
 *
 * @typedef {Object} EagerPlan
 * @property {'eager'} kind
 * @property {Array<NormalizedDocument>} documents
 */

/**
 * Lazy synchronous plan: documents are pulled one at a time from an
 * iterable, so a 30 000-document stream never keeps the corpus in memory.
 *
 * @typedef {Object} LazySyncPlan
 * @property {'lazy-sync'} kind
 * @property {Iterable<unknown>} source
 */

/**
 * Lazy asynchronous plan.
 *
 * @typedef {Object} LazyAsyncPlan
 * @property {'lazy-async'} kind
 * @property {AsyncIterable<unknown>} source
 */

/**
 * @typedef {EagerPlan | LazySyncPlan | LazyAsyncPlan} BatchPlan
 */

/**
 * @param {unknown} input
 * @returns {input is AsyncIterable<unknown>}
 */
function isAsyncIterableInput(input) {
  return (
    input !== null &&
    typeof input === 'object' &&
    typeof (
      /** @type {Record<symbol, unknown>} */ (input)[Symbol.asyncIterator]
    ) === 'function'
  )
}

/**
 * @param {unknown} input
 * @returns {input is Iterable<unknown>}
 */
function isSyncIterableInput(input) {
  return (
    input !== null &&
    typeof input === 'object' &&
    typeof (/** @type {Record<symbol, unknown>} */ (input)[Symbol.iterator]) ===
      'function'
  )
}

/**
 * Build a synchronous execution plan. Generic sync iterables become lazy
 * plans; everything else is normalized into an eager document list.
 *
 * @param {unknown} input
 * @returns {BatchPlan}
 */
function createPlanSync(input) {
  if (
    isSyncIterableInput(input) &&
    !Array.isArray(input) &&
    !(input instanceof Uint8Array) &&
    !looksLikeAVFile(input)
  ) {
    return {kind: 'lazy-sync', source: input}
  }

  if (isAsyncIterableInput(input)) {
    throw new TypeError(
      'An async iterable can only be used with the async `processBatch` API'
    )
  }

  return {kind: 'eager', documents: collectDocuments(input)}
}

/**
 * Build an execution plan, accepting async iterables.
 *
 * @param {unknown} input
 * @returns {Promise<BatchPlan>}
 */
async function createPlanAsync(input) {
  if (isAsyncIterableInput(input)) {
    return {kind: 'lazy-async', source: input}
  }

  if (
    isSyncIterableInput(input) &&
    !Array.isArray(input) &&
    !(input instanceof Uint8Array) &&
    !looksLikeAVFile(input)
  ) {
    return {kind: 'lazy-sync', source: input}
  }

  return {kind: 'eager', documents: await collectDocumentsAsync(input)}
}

/**
 * Durable document journal plus atomic `state.json`.
 */
class Checkpoint {
  /**
   * @param {string} directory
   */
  constructor(directory) {
    this.dir = directory
    this.journalPath = path.join(directory, JOURNAL_FILE)
    this.statePath = path.join(directory, STATE_FILE)
    /** @type {Map<number, Record<string, unknown>>} */
    this.done = new Map()
    /** @type {Array<Record<string, unknown>>} */
    this.failedEvents = []
    /** @type {Record<string, unknown> | null} */
    this.state = null
    /** @type {number} */
    this.fd = -1
    /** @type {number} */
    this.tmpSeq = 0
  }

  /**
   * Remove journal/state leftovers (used by `reset: true`).
   *
   * @returns {void}
   */
  resetFiles() {
    for (const file of [this.journalPath, this.statePath]) {
      try {
        unlinkSync(file)
      } catch {
        // Missing is fine.
      }
    }
  }

  /**
   * Create the directory, replay the journal (repairing a torn final line)
   * and open the append fd.
   *
   * @returns {this}
   */
  open() {
    mkdirSync(this.dir, {recursive: true})

    if (existsSync(this.journalPath)) {
      this.replay()
    }

    if (existsSync(this.statePath)) {
      try {
        this.state = JSON.parse(readFileSync(this.statePath, 'utf8'))
      } catch {
        // A corrupt state file is ignored; the journal is the source of truth.
        this.state = null
      }
    }

    this.fd = openSync(this.journalPath, 'a')
    return this
  }

  /**
   * @returns {void}
   */
  replay() {
    const buffer = readFileSync(this.journalPath)
    const text = buffer.toString('utf8')
    const lastNewline = text.lastIndexOf('\n')
    const completePrefix =
      lastNewline === -1 ? '' : text.slice(0, lastNewline + 1)
    const tail = lastNewline === -1 ? text : text.slice(lastNewline + 1)

    for (const line of completePrefix.split('\n')) {
      if (line.length === 0) {
        continue
      }

      try {
        this.ingest(/** @type {Record<string, unknown>} */ (JSON.parse(line)))
      } catch {
        // A malformed complete line should not exist; ignore defensively.
      }
    }

    if (tail.length > 0) {
      let tailValid = false
      try {
        this.ingest(/** @type {Record<string, unknown>} */ (JSON.parse(tail)))
        tailValid = true
      } catch {
        tailValid = false
      }

      if (!tailValid) {
        // Torn record from a process killed mid-append: drop the partial tail.
        truncateSync(
          this.journalPath,
          Buffer.byteLength(completePrefix, 'utf8')
        )
      }
    }
  }

  /**
   * @param {Record<string, unknown>} event
   * @returns {void}
   */
  ingest(event) {
    if (event && event.t === 'done' && typeof event.i === 'number') {
      this.done.set(event.i, event)
    } else if (event && event.t === 'failed') {
      this.failedEvents.push(event)
    }
  }

  /**
   * Append one journal event as a single write plus newline.
   *
   * @param {Record<string, unknown>} event
   * @returns {void}
   */
  append(event) {
    writeSync(this.fd, JSON.stringify(event) + '\n')
  }

  /**
   * Atomically replace `state.json` (tmp file + rename).
   *
   * @param {Record<string, unknown>} state
   * @returns {void}
   */
  writeState(state) {
    this.tmpSeq++
    const temporary = path.join(
      this.dir,
      STATE_TMP_PREFIX + process.pid + '-' + this.tmpSeq + '.tmp'
    )
    writeFileSync(temporary, JSON.stringify(state))
    renameSync(temporary, this.statePath)
  }

  /**
   * @returns {void}
   */
  close() {
    if (this.fd !== -1) {
      try {
        closeSync(this.fd)
      } finally {
        this.fd = -1
      }
    }
  }
}

/**
 * Serialize a compiler value for journal storage.
 *
 * @param {unknown} value
 * @returns {{kind: 'string'|'u8'|'other', data?: string, omitted?: boolean}}
 */
function encodeStoredValue(value) {
  if (typeof value === 'string') {
    return {kind: 'string', data: value}
  }

  if (value instanceof Uint8Array) {
    return {kind: 'u8', data: Buffer.from(value).toString('base64')}
  }

  if (value === undefined) {
    return {kind: 'other', omitted: true}
  }

  try {
    return {kind: 'other', data: JSON.stringify(value)}
  } catch {
    return {kind: 'other', omitted: true}
  }
}

/**
 * @param {{kind: string, data?: string}} stored
 * @returns {unknown}
 */
function decodeStoredValue(stored) {
  if (!stored) {
    return undefined
  }

  if (stored.kind === 'string') {
    return stored.data
  }

  if (stored.kind === 'u8' && typeof stored.data === 'string') {
    return new Uint8Array(Buffer.from(stored.data, 'base64'))
  }

  if (stored.kind === 'other' && typeof stored.data === 'string') {
    try {
      return JSON.parse(stored.data)
    } catch {
      return undefined
    }
  }

  return undefined
}

/**
 * Run one document through the processor's phases synchronously.
 *
 * @param {Processor} processor
 * @param {NormalizedDocument} document
 * @returns {{tree: Node, file: VFile, compileResult: unknown}}
 */
function processDocumentSync(processor, document) {
  processor.freeze()
  const file = toVFile(document.source)
  const tree = /** @type {Node} */ (processor.parse(file))
  const resultingTree = /** @type {Node} */ (processor.runSync(tree, file))
  const compileResult = processor.stringify(resultingTree, file)
  assignCompileResult(file, compileResult)
  return {tree: resultingTree || tree, file, compileResult}
}

/**
 * Run one document through the processor's phases asynchronously.
 *
 * @param {Processor} processor
 * @param {NormalizedDocument} document
 * @returns {Promise<{tree: Node, file: VFile, compileResult: unknown}>}
 */
async function processDocumentAsync(processor, document) {
  processor.freeze()
  const file = toVFile(document.source)
  const tree = /** @type {Node} */ (processor.parse(file))
  const resultingTree = /** @type {Node} */ (await processor.run(tree, file))
  const compileResult = processor.stringify(resultingTree || tree, file)
  assignCompileResult(file, compileResult)
  return {tree: resultingTree || tree, file, compileResult}
}

/**
 * Mirror `Processor#process` result assignment.
 *
 * @param {VFile} file
 * @param {unknown} compileResult
 * @returns {void}
 */
function assignCompileResult(file, compileResult) {
  if (looksLikeAValue(compileResult)) {
    file.value = /** @type {string | Uint8Array} */ (compileResult)
  } else {
    file.result = compileResult
  }
}

/**
 * The resumable batch transaction.
 *
 * Construct with {@link openBatch} or `new BatchTransaction(...)`, then call
 * {@link BatchTransaction#run} (async, supports async transforms) or
 * {@link BatchTransaction#runSync}.
 *
 * @template {Processor} [P=Processor]
 */
export class BatchTransaction {
  /**
   * @param {P} processor
   * @param {BatchPlan | Array<NormalizedDocument>} planOrDocuments
   *   An execution plan (from {@link createPlanSync}/{@link createPlanAsync})
   *   or a plain normalized document array.
   * @param {BatchOptions} [options]
   */
  constructor(processor, planOrDocuments, options = {}) {
    this.processor = processor
    /** @type {BatchPlan} */
    this.plan = Array.isArray(planOrDocuments)
      ? {kind: 'eager', documents: planOrDocuments}
      : planOrDocuments
    /** @type {Array<NormalizedDocument> | null} */
    this.documents = this.plan.kind === 'eager' ? this.plan.documents : null
    this.options = options

    this.batchId =
      options.batchId ||
      'batch-' +
        Date.now().toString(36) +
        '-' +
        createHash('sha1')
          .update(Math.random().toString(36))
          .digest('hex')
          .slice(0, 8)

    const automaticFingerprint = fingerprintProcessor(processor)
    this.configFingerprint = options.configFingerprint || automaticFingerprint
    const planMaterial =
      this.plan.kind === 'eager'
        ? {
            mode: 'eager',
            documents: this.plan.documents.map((document) => [
              document.index,
              document.id,
              document.hash
            ]),
            config: this.configFingerprint
          }
        : {mode: this.plan.kind, config: this.configFingerprint}
    this.planHash = sha256(
      canonical({format: BATCH_FORMAT_VERSION, ...planMaterial})
    ).slice(0, 32)

    /** Ordered ids; pre-filled for eager plans, grown for lazy streams. */
    /** @type {Array<string>} */
    this.order = this.documents
      ? this.documents.map((document) => document.id)
      : []
    this.seen = 0
    /** @type {NormalizedDocument | null} */
    this.currentDocument = null

    /** @type {AbortController} */
    this.controller = new AbortController()
    if (options.signal) {
      if (options.signal.aborted) {
        this.controller.abort()
      } else {
        options.signal.addEventListener('abort', () => this.cancel(), {
          once: true
        })
      }
    }

    /** @type {Checkpoint | null} */
    this.checkpoint = options.checkpointDir
      ? new Checkpoint(options.checkpointDir)
      : null
    if (this.checkpoint && options.reset) {
      this.checkpoint.resetFiles()
    }

    if (this.checkpoint) {
      this.checkpoint.open()
    }

    /** @type {Array<BatchResultEntry>} */
    this.results = []
    /** @type {Array<BatchFailure>} */
    this.failures = []
    this.succeeded = 0
    this.failed = 0
    this.processed = 0
    this.skipped = 0
    this.cursor = 0
    this.startedAt = 0
    this.durationMs = 0
    this.recovered = Boolean(this.checkpoint && this.checkpoint.done.size > 0)
    /** @type {BatchReport | null} */
    this.report = null
    /** @type {Promise<BatchReport> | null} */
    this._runPromise = null
    this._syncRan = false
  }

  /**
   * Request cooperative cancellation. The current document (if any) runs to
   * completion; no further documents are started. The verified prefix is
   * checkpointed and a new transaction over the same directory resumes it.
   *
   * @returns {void}
   */
  cancel() {
    this.controller.abort()
  }

  /**
   * Close the checkpoint fd. The run loops close it automatically when they
   * finish; this is for transactions that were opened but never run.
   *
   * @returns {void}
   */
  close() {
    if (this.checkpoint) {
      this.checkpoint.close()
    }
  }

  /**
   * @returns {boolean}
   */
  isCanceled() {
    return this.controller.signal.aborted
  }

  /**
   * Iterate normalized documents for the synchronous loop (eager array or
   * lazy sync iterable).
   *
   * @returns {Generator<NormalizedDocument, void, undefined>}
   */
  *syncDocuments() {
    if (this.documents) {
      for (const document of this.documents) {
        yield document
      }

      return
    }

    if (this.plan.kind === 'lazy-sync') {
      let index = 0
      for (const raw of this.plan.source) {
        const {id, source} = normalizeEntry(raw, index)
        yield {index, id, source, hash: hashSource(source)}
        index++
      }
    }
  }

  /**
   * Iterate normalized documents for the asynchronous loop.
   *
   * @returns {AsyncGenerator<NormalizedDocument, void, undefined>}
   */
  async *asyncDocuments() {
    if (this.documents) {
      for (const document of this.documents) {
        yield document
      }

      return
    }

    if (this.plan.kind === 'lazy-async') {
      let index = 0
      for await (const raw of this.plan.source) {
        const {id, source} = normalizeEntry(raw, index)
        yield {index, id, source, hash: hashSource(source)}
        index++
      }
    } else if (this.plan.kind === 'lazy-sync') {
      let index = 0
      for (const raw of this.plan.source) {
        const {id, source} = normalizeEntry(raw, index)
        yield {index, id, source, hash: hashSource(source)}
        index++
      }
    }
  }

  /**
   * Total document count when known (eager plans), otherwise `null` for
   * lazy streams.
   *
   * @returns {number | null}
   */
  totalCount() {
    return this.documents ? this.documents.length : null
  }

  /**
   * Execute the batch asynchronously (async transforms supported).
   *
   * @returns {Promise<BatchReport>}
   */
  run() {
    this._runPromise ||= this.runAsync()
    return this._runPromise
  }

  /**
   * Execute the batch synchronously. Throws the same “finished async” error
   * as `processSync` when an asynchronous transformer is configured.
   *
   * @returns {BatchReport}
   */
  runSync() {
    if (this._syncRan) {
      throw new Error(
        'BatchTransaction#runSync can only be called once per transaction'
      )
    }

    this._syncRan = true
    const recovered = this.prepare()
    if (recovered) {
      return recovered
    }

    return this.loopSync()
  }

  /**
   * @returns {Promise<BatchReport>}
   */
  async runAsync() {
    const recovered = this.prepare()
    if (recovered) {
      return recovered
    }

    return this.loopAsync()
  }

  /**
   * Validate the plan, short-circuit an already-complete checkpoint and
   * publish the initial `running` state.
   *
   * @returns {BatchReport | null}
   */
  prepare() {
    this.assertPlan()

    // Already fully committed by a previous run (e.g. restart after completion).
    // Only eager plans can short-circuit without re-consuming the source.
    if (
      this.documents &&
      this.checkpoint &&
      this.checkpoint.done.size === this.documents.length
    ) {
      const report = this.buildRecoveredReport()
      this.close()
      return report
    }

    this.startedAt = Date.now()
    this.cursor = 0
    this.writeState('running', {cursor: 0})
    return null
  }

  /**
   * @returns {void}
   */
  assertPlan() {
    const stored = this.checkpoint?.state
    if (
      stored &&
      typeof stored.planHash === 'string' &&
      stored.planHash !== this.planHash
    ) {
      throw new BatchPlanMismatchError(
        'Checkpoint at `' +
          this.options.checkpointDir +
          '` belongs to a different ' +
          'batch plan (document list or processor configuration changed). Use a new ' +
          'checkpoint directory or pass `reset: true` to start over.'
      )
    }
  }

  /**
   * Verify a re-supplied document against the record stored when its prefix
   * entry was committed. This catches per-document plan drift even when the
   * coarse state fingerprint is absent (e.g. a crash before state rewrite).
   *
   * @param {NormalizedDocument} document
   * @param {Record<string, unknown>} record
   * @returns {void}
   */
  assertDocumentMatches(document, record) {
    const storedHash = typeof record.h === 'string' ? record.h : undefined
    const storedId = typeof record.id === 'string' ? record.id : undefined
    if (
      (storedHash && storedHash !== document.hash) ||
      (storedId && storedId !== document.id)
    ) {
      throw new BatchPlanMismatchError(
        'Checkpoint document at index ' +
          document.index +
          ' (`' +
          document.id +
          '`) does not match the verified prefix record (`' +
          (storedId || '?') +
          '`). The document plan changed; use a new checkpoint directory or `reset: true`.'
      )
    }
  }

  /**
   * @returns {BatchReport}
   */
  buildRecoveredReport() {
    /** @type {Array<BatchResultEntry>} */
    const results = []
    for (const document of this.documents || []) {
      const record = this.checkpoint?.done.get(document.index)
      if (record) {
        this.assertDocumentMatches(document, record)
        results.push(this.entryFromRecord(document, record, true))
        this.succeeded++
        this.skipped++
      }
    }

    this.seen = results.length
    this.cursor = this.documents ? this.documents.length : results.length
    this.durationMs = 0
    const report = this.finalizeReport('completed', results, undefined)
    this.report = report
    return report
  }

  /**
   * @returns {BatchReport}
   */
  loopSync() {
    try {
      for (const document of this.syncDocuments()) {
        this.noteDocument(document)
        if (this.isCanceled()) {
          return this.finishCanceled()
        }

        const record = this.checkpoint?.done.get(document.index)
        if (record) {
          this.assertDocumentMatches(document, record)
          const entry = this.entryFromRecord(document, record, true)
          this.results.push(entry)
          this.succeeded++
          this.skipped++
          this.emitItem(entry)
          this.emitProgress('running', document)
          continue
        }

        let outcome
        try {
          outcome = processDocumentSync(this.processor, document)
        } catch (error) {
          const failure = this.handleDocumentError(
            document,
            /** @type {Error} */ (error)
          )
          if (this.options.onError !== 'continue') {
            return this.finishFailed(/** @type {Error} */ (error), failure)
          }

          continue
        }

        this.commitSuccess(document, outcome, Date.now())
      }

      return this.finishCompleted()
    } finally {
      this.close()
    }
  }

  /**
   * Track the document currently entering the loop (cursor, lazy order/seen).
   *
   * @param {NormalizedDocument} document
   * @returns {void}
   */
  noteDocument(document) {
    this.currentDocument = document
    this.cursor = document.index
    this.seen++
    if (!this.documents && !this.order.includes(document.id)) {
      this.order.push(document.id)
    }
  }

  /**
   * @returns {Promise<BatchReport>}
   */
  async loopAsync() {
    try {
      for await (const document of this.asyncDocuments()) {
        this.noteDocument(document)
        if (this.isCanceled()) {
          return this.finishCanceled()
        }

        const record = this.checkpoint?.done.get(document.index)
        if (record) {
          this.assertDocumentMatches(document, record)
          const entry = this.entryFromRecord(document, record, true)
          this.results.push(entry)
          this.succeeded++
          this.skipped++
          this.emitItem(entry)
          this.emitProgress('running', document)
          continue
        }

        let outcome
        try {
          outcome = await processDocumentAsync(this.processor, document)
        } catch (error) {
          const failure = this.handleDocumentError(
            document,
            /** @type {Error} */ (error)
          )
          if (this.options.onError !== 'continue') {
            return this.finishFailed(/** @type {Error} */ (error), failure)
          }

          continue
        }

        this.commitSuccess(document, outcome, Date.now())
      }

      return this.finishCompleted()
    } finally {
      this.close()
    }
  }

  /**
   * @param {NormalizedDocument} document
   * @param {{tree: Node, file: VFile, compileResult: unknown}} outcome
   * @param {number} startedAt
   * @returns {BatchResultEntry}
   */
  commitSuccess(document, outcome, startedAt) {
    const {tree, file, compileResult} = outcome
    const durationMs = Math.max(0, Date.now() - startedAt)
    const entry = /** @type {BatchResultEntry} */ ({
      index: document.index,
      id: document.id,
      ok: true,
      resumed: false,
      durationMs
    })

    // Map the compiler output exactly like Processor#process does:
    // value-like results go to `file.value`, everything else to `file.result`.
    if (this.options.retainResults !== false) {
      if (looksLikeAValue(compileResult)) {
        entry.value = /** @type {string | Uint8Array} */ (compileResult)
      } else {
        entry.result = compileResult
      }
    }

    if (this.options.includeTrees) {
      entry.tree = tree
    }

    if (this.options.includeFiles) {
      entry.file = file
    }

    // The full live item (always with tree/file) goes to the observer first;
    // the durable record is written immediately after so a crash never leaves
    // an observed-but-uncheckpointed gap in the prefix accounting.
    this.emitItem(
      /** @type {BatchResultEntry & {tree?: Node, file?: VFile}} */ ({
        ...entry,
        tree,
        file
      })
    )

    if (this.checkpoint) {
      const storedValue = encodeStoredValue(compileResult)
      /** @type {Record<string, unknown>} */
      const event = {
        t: 'done',
        v: BATCH_FORMAT_VERSION,
        i: document.index,
        id: document.id,
        h: document.hash,
        at: new Date().toISOString(),
        ms: durationMs,
        value: storedValue
      }
      if (this.options.persistTrees) {
        event.tree = tree
      }

      // The full envelope (including the output payload) is durable in the
      // journal. The in-memory `done` index only contains records replayed
      // from a pre-existing checkpoint; a document committed in this run is
      // never revisited by the forward-only loop, so no live marker is kept
      // (this is what keeps a 30 000-document streaming run bounded).
      this.checkpoint.append(event)
    }

    this.results.push(entry)
    this.succeeded++
    this.processed++

    this.emitProgress('running', document)

    if (this.checkpoint && this.processed % STATE_FLUSH_EVERY === 0) {
      this.writeState('running', {cursor: this.cursor + 1})
    }

    return entry
  }

  /**
   * @param {NormalizedDocument} document
   * @param {Error} error
   * @returns {BatchFailure}
   */
  handleDocumentError(document, error) {
    const failure = {
      index: document.index,
      id: document.id,
      name: error && error.name ? error.name : 'Error',
      message: error && error.message ? error.message : String(error)
    }
    this.failures.push(failure)
    this.failed++

    if (this.checkpoint) {
      this.checkpoint.append({
        t: 'failed',
        v: BATCH_FORMAT_VERSION,
        i: document.index,
        id: document.id,
        at: new Date().toISOString(),
        error: {
          name: failure.name,
          message: failure.message,
          stack: error.stack || ''
        }
      })
    }

    if (this.options.onErrorItem) {
      try {
        this.options.onErrorItem(error, {
          index: document.index,
          id: document.id
        })
      } catch {
        // Observer errors must not mask the processing failure.
      }
    }

    // In `continue` mode the failed entry is part of the ordered result list.
    if (this.options.onError === 'continue') {
      this.results.push({
        index: document.index,
        id: document.id,
        ok: false,
        resumed: false,
        error: {name: failure.name, message: failure.message}
      })
      this.emitProgress('running', document)
    }

    return failure
  }

  /**
   * @param {NormalizedDocument} document
   * @param {Record<string, unknown>} record
   * @param {boolean} resumed
   * @returns {BatchResultEntry}
   */
  entryFromRecord(document, record, resumed) {
    const entry = /** @type {BatchResultEntry} */ ({
      index: document.index,
      id: document.id,
      ok: true,
      resumed
    })

    const stored = /** @type {{kind: string, data?: string} | undefined} */ (
      record.value
    )
    if (stored && this.options.retainResults !== false) {
      const value = decodeStoredValue(stored)
      if (looksLikeAValue(value)) {
        entry.value = /** @type {string | Uint8Array} */ (value)
      } else if (value !== undefined) {
        entry.result = value
      }
    }

    if (this.options.persistTrees && record.tree) {
      entry.tree = /** @type {Node} */ (record.tree)
    }

    if (typeof record.ms === 'number') {
      entry.durationMs = record.ms
    }

    return entry
  }

  /**
   * @param {BatchResultEntry} item
   * @returns {void}
   */
  emitItem(item) {
    if (this.options.onItem) {
      this.options.onItem(item)
    }
  }

  /**
   * @param {string} status
   * @param {NormalizedDocument} document
   * @returns {void}
   */
  emitProgress(status, document) {
    if (this.options.onProgress) {
      this.options.onProgress({
        batchId: this.batchId,
        total: this.totalCount() ?? this.seen,
        index: document.index,
        id: document.id,
        succeeded: this.succeeded,
        failed: this.failed,
        skipped: this.skipped,
        status
      })
    }
  }

  /**
   * @param {string} status
   * @param {Record<string, unknown>} [extra]
   * @returns {void}
   */
  writeState(status, extra) {
    if (!this.checkpoint) {
      return
    }

    this.checkpoint.writeState({
      format: BATCH_FORMAT_VERSION,
      batchId: this.batchId,
      planHash: this.planHash,
      status,
      total: this.totalCount() ?? this.seen,
      order: this.order,
      succeeded: this.succeeded,
      failed: this.failed,
      processed: this.processed,
      skipped: this.skipped,
      updatedAt: new Date().toISOString(),
      cursor: this.cursor,
      ...extra
    })
  }

  /**
   * @returns {BatchReport}
   */
  finishCompleted() {
    this.cursor = this.totalCount() ?? this.seen
    const status = this.failed > 0 ? 'completed-with-errors' : 'completed'
    this.writeState(status, {cursor: this.cursor})
    return this.finalizeReport(status, this.results, undefined)
  }

  /**
   * @returns {BatchReport}
   */
  finishCanceled() {
    this.writeState('canceled', {cursor: this.cursor})
    const report = this.finalizeReport('canceled', this.results, undefined)
    if (this.options.throwOnCancel) {
      throw new BatchCanceledError(
        this.succeeded,
        this.totalCount() ?? this.seen
      )
    }

    return report
  }

  /**
   * @param {Error} error
   * @param {BatchFailure} _failure
   * @returns {BatchReport}
   */
  finishFailed(error, _failure) {
    this.writeState('failed', {
      cursor: this.cursor,
      lastError: {name: error.name, message: error.message}
    })
    const report = this.finalizeReport('failed', this.results, error)
    if (this.options.throwOnError) {
      const id = this.currentDocument?.id || String(this.cursor)
      throw new BatchProcessingError(error, this.cursor, id)
    }

    return report
  }

  /**
   * @param {BatchReport['status']} status
   * @param {Array<BatchResultEntry>} results
   * @param {Error | undefined} fatalError
   * @returns {BatchReport}
   */
  finalizeReport(status, results, fatalError) {
    this.durationMs = Date.now() - this.startedAt
    /** @type {Map<string, BatchResultEntry>} */
    const byId = new Map()
    for (const entry of results) {
      byId.set(entry.id, entry)
    }

    const report = /** @type {BatchReport} */ ({
      version: BATCH_FORMAT_VERSION,
      batchId: this.batchId,
      status,
      total: this.totalCount() ?? this.seen,
      order: this.order,
      succeeded: this.succeeded,
      failed: this.failed,
      processed: this.processed,
      skipped: this.skipped,
      cursor: this.cursor,
      results,
      byId,
      errors: this.failures,
      checkpointDir: this.options.checkpointDir,
      resumed: this.recovered || this.skipped > 0,
      durationMs: this.durationMs,
      fatalError
    })
    this.report = report
    return report
  }
}

/**
 * Run a batch to completion (or cancellation/failure) with an async-capable
 * pipeline. Creates a transaction internally; pass `options.checkpointDir` to
 * make the run resumable.
 *
 * @param {Processor} processor
 * @param {BatchInput} input
 * @param {BatchOptions} [options]
 * @returns {Promise<BatchReport>}
 */
export async function processBatch(processor, input, options = {}) {
  const plan = await createPlanAsync(input)
  const transaction = new BatchTransaction(processor, plan, options)
  try {
    return await transaction.run()
  } finally {
    transaction.close()
  }
}

/**
 * Synchronous counterpart of {@link processBatch}. Supports only
 * synchronous transformers (like `processor.processSync`).
 *
 * @param {Processor} processor
 * @param {BatchInput} input
 * @param {BatchOptions} [options]
 * @returns {BatchReport}
 */
export function processBatchSync(processor, input, options = {}) {
  const plan = createPlanSync(input)
  const transaction = new BatchTransaction(processor, plan, options)
  try {
    return transaction.runSync()
  } finally {
    transaction.close()
  }
}

/**
 * Open (and recover) a durable batch transaction without running it.
 *
 * @param {Processor} processor
 * @param {string} checkpointDirectory
 *   Directory containing (or to contain) `journal.jsonl` and `state.json`.
 * @param {BatchInput} input
 * @param {BatchOptions} [options]
 * @returns {BatchTransaction}
 */
export function openBatch(processor, checkpointDirectory, input, options = {}) {
  const plan = createPlanSync(input)
  const transaction = new BatchTransaction(processor, plan, {
    ...options,
    checkpointDir: checkpointDirectory
  })
  return transaction
}

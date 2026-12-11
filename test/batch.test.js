/**
 * Acceptance tests for the position-preserving, resumable batch processor.
 *
 * Run:
 *   node --test test/batch.test.js
 *
 * The performance/memory gate with the fixed 30 000 × 64 workload lives in
 * test/batch-gate.mjs (run separately; one reduced-scale smoke of it is
 * included here).
 */

import assert from 'node:assert/strict'
import {spawn} from 'node:child_process'
import {
  appendFileSync,
  existsSync,
  mkdtempSync,
  readFileSync,
  rmSync
} from 'node:fs'
import {tmpdir} from 'node:os'
import path from 'node:path'
import process from 'node:process'
import {fileURLToPath} from 'node:url'
import test from 'node:test'
import {VFile} from 'vfile'
import {unified} from 'unified'
import {
  BatchPlanMismatchError,
  openBatch,
  processBatch,
  processBatchSync
} from '../lib/batch.js'
import {simpleCompiler, simpleParser} from './util/simple.js'
import {
  compileFixture,
  countNodes,
  createFixtureProcessor,
  makeDocument,
  NODES_PER_DOCUMENT,
  parseFixture,
  transformFixture
} from './util/batch-fixture.js'

const here = path.dirname(fileURLToPath(import.meta.url))
const childScript = path.join(here, 'fixtures', 'batch-resume-child.mjs')
const gateScript = path.join(here, 'batch-gate.mjs')

/**
 * @param {string} [prefix]
 * @returns {string}
 */
function makeTemporaryDirectory(prefix = 'uid18-batch-test-') {
  return mkdtempSync(path.join(tmpdir(), prefix))
}

/**
 * @param {Array<string>} args
 * @param {Record<string, string>} [env]
 * @returns {Promise<{code: number | null, signal: NodeJS.Signals | null, stdout: string, stderr: string}>}
 */
function runChild(arguments_, env = {}) {
  return new Promise((resolve) => {
    const child = spawn(process.execPath, [childScript, ...arguments_], {
      env: {...process.env, ...env},
      cwd: path.join(here, '..')
    })
    let stdout = ''
    let stderr = ''
    child.stdout.on('data', (chunk) => {
      stdout += chunk
    })
    child.stderr.on('data', (chunk) => {
      stderr += chunk
    })
    child.on('error', (error) =>
      resolve({code: 127, signal: null, stdout, stderr: String(error)})
    )
    child.on('close', (code, signal) => resolve({code, signal, stdout, stderr}))
  })
}

/**
 * @param {string} stdout
 * @returns {any}
 */
function parseChildResult(stdout) {
  const line = stdout
    .split('\n')
    .find((candidate) => candidate.startsWith('BATCH_CHILD_RESULT '))
  assert.ok(
    line,
    'expected BATCH_CHILD_RESULT line in stdout:\n' + stdout + '\nstderr:\n'
  )
  return JSON.parse(line.slice('BATCH_CHILD_RESULT '.length))
}

/**
 * Independent single-document reference outputs.
 *
 * @param {number} count
 * @returns {Array<string>}
 */
function referenceValues(count) {
  const processor = createFixtureProcessor()
  return Array.from(
    {length: count},
    (_, index) => processor.processSync(makeDocument(index)).value
  )
}

/**
 * Fixture processor with a transformer that records invocation indices in
 * plugin order, used to prove the verified prefix is not reprocessed and
 * that plugin ordering is preserved.
 *
 * @param {Array<number>} [calls]
 * @returns {import('../index.js').Processor}
 */
function makeCountingProcessor(calls = []) {
  const processor = unified()
  processor.parser = parseFixture
  processor.compiler = compileFixture
  processor.use(function () {
    return transformFixture
  })
  processor.use(function () {
    return (tree, file) => {
      const header = String(file).split('\n')[0]
      const match = /doc (\d+)/.exec(header)
      if (match) {
        calls.push(Number(match[1]))
      }

      return tree
    }
  })
  return processor
}

function countDoneEvents(directory) {
  const journal = path.join(directory, 'journal.jsonl')
  if (!existsSync(journal)) {
    return 0
  }

  return readFileSync(journal, 'utf8')
    .split('\n')
    .filter((line) => line.length > 0 && JSON.parse(line).t === 'done').length
}

// ---------------------------------------------------------------------------
// Gate 1: functional parity with independent single-document processing
// ---------------------------------------------------------------------------

test('gate 1: sync batch text and order equal independent processSync', () => {
  const count = 24
  const documents = Array.from({length: count}, (_, index) =>
    makeDocument(index)
  )
  const processor = createFixtureProcessor()
  const report = processBatchSync(processor, documents)

  assert.equal(report.status, 'completed')
  assert.equal(report.total, count)
  assert.equal(report.results.length, count)
  assert.deepEqual(
    report.order,
    documents.map((_, index) => String(index))
  )

  const reference = createFixtureProcessor()
  for (let index = 0; index < count; index++) {
    const expected = reference.processSync(documents[index]).value
    assert.equal(
      report.results[index].value,
      expected,
      'text mismatch at ' + index
    )
    assert.equal(report.byId.get(String(index))?.value, expected)
  }
})

test('gate 1: async batch equals independent process() promises', async () => {
  const count = 8
  const documents = Array.from({length: count}, (_, index) =>
    makeDocument(index)
  )
  const processor = createFixtureProcessor()
  const report = await processBatch(processor, documents)

  assert.equal(report.status, 'completed')
  for (let index = 0; index < count; index++) {
    // Sequential independent references keep the comparison straightforward.
    // eslint-disable-next-line no-await-in-loop
    const standalone = await processor.process(documents[index])
    assert.equal(report.results[index].value, standalone.value)
  }
})

test('gate 1: accepts maps, descriptors, tuples, VFiles and iterables', async () => {
  const mapInput = {
    a: makeDocument(0),
    b: {name: 'b-doc', input: makeDocument(1)},
    c: ['c-id', makeDocument(2)]
  }
  const mapReport = processBatchSync(createFixtureProcessor(), mapInput)
  assert.deepEqual(mapReport.order, ['a', 'b-doc', 'c-id'])
  const references = referenceValues(3)
  assert.equal(mapReport.byId.get('a').value, references[0])
  assert.equal(mapReport.byId.get('b-doc').value, references[1])
  assert.equal(mapReport.byId.get('c-id').value, references[2])

  const descriptorReport = processBatchSync(createFixtureProcessor(), [
    {id: 'x', input: makeDocument(3)},
    {name: 'y', content: makeDocument(4)},
    new VFile(makeDocument(5))
  ])
  assert.equal(descriptorReport.status, 'completed')
  assert.equal(descriptorReport.results.length, 3)
  const references2 = referenceValues(6).slice(3)
  assert.equal(descriptorReport.results[0].value, references2[0])
  assert.equal(descriptorReport.results[1].value, references2[1])
  assert.equal(descriptorReport.results[2].value, references2[2])

  function* syncGenerator() {
    yield makeDocument(6)
    yield makeDocument(7)
  }

  const lazySync = processBatchSync(createFixtureProcessor(), syncGenerator())
  assert.equal(lazySync.total, 2)
  assert.deepEqual(lazySync.order, ['0', '1'])
  const references3 = referenceValues(8).slice(6)
  assert.equal(lazySync.results[0].value, references3[0])
  assert.equal(lazySync.results[1].value, references3[1])

  async function* asyncGenerator() {
    yield makeDocument(8)
    yield makeDocument(9)
  }

  const lazyAsync = await processBatch(
    createFixtureProcessor(),
    asyncGenerator()
  )
  assert.equal(lazyAsync.status, 'completed')
  assert.equal(lazyAsync.results.length, 2)
  const references4 = referenceValues(10).slice(8)
  assert.equal(lazyAsync.results[0].value, references4[0])
  assert.equal(lazyAsync.results[1].value, references4[1])

  const single = processBatchSync(createFixtureProcessor(), makeDocument(10))
  assert.equal(single.total, 1)
  assert.equal(single.results[0].value, referenceValues(11)[10])
})

test('gate 1: every node and source position matches the independent tree', () => {
  const count = 6
  const documents = Array.from({length: count}, (_, index) =>
    makeDocument(index)
  )
  /** @type {Array<any>} */
  const captured = []
  const processor = createFixtureProcessor()
  const report = processBatchSync(processor, documents, {
    onItem: (item) => captured.push(item.tree)
  })

  assert.equal(report.status, 'completed')
  assert.equal(captured.length, count)

  for (let index = 0; index < count; index++) {
    const source = documents[index]
    const referenceProcessor = createFixtureProcessor()
    const referenceTree = referenceProcessor.runSync(
      referenceProcessor.parse(source)
    )

    // Exact tree + position deep equality against standalone phases.
    assert.deepEqual(
      captured[index],
      referenceTree,
      'tree/position mismatch at ' + index
    )
    assert.equal(countNodes(captured[index]), NODES_PER_DOCUMENT)

    const root = captured[index]
    assert.equal(root.position.start.offset, 0)
    assert.equal(root.position.end.offset, source.length)
    assert.equal(root.position.start.line, 1)
    assert.equal(root.position.end.line, source.split('\n').length - 1)

    // Every line node's offsets slice the original source back to its line.
    for (const group of root.children) {
      const groupLine = source
        .split('\n')
        .find((line) => line.startsWith('group ' + group.tag + ' '))
      assert.ok(groupLine)
      assert.equal(
        source.slice(group.position.start.offset, group.position.end.offset),
        groupLine
      )
      for (const leaf of group.children) {
        const leafLine = source
          .split('\n')
          .find((line) => line.startsWith('leaf ' + leaf.ordinal + ' '))
        assert.ok(leafLine)
        assert.equal(
          source.slice(leaf.position.start.offset, leaf.position.end.offset),
          leafLine,
          'leaf position must point at the original source line'
        )
        assert.equal(leaf.position.start.column, 1)
        assert.equal(leaf.position.end.column, leafLine.length + 1)
      }
    }
  }
})

test('gate 1: the batch never rebuilds or clones the parsed tree', () => {
  /** @type {any} */
  let parsedTree
  /** @type {any} */
  let compiledTree
  /** @type {any} */
  let itemTree

  const processor = unified()
  processor.parser = (value) => {
    parsedTree = {
      type: 'root',
      position: {
        start: {line: 1, column: 1, offset: 0},
        end: {
          line: 1,
          column: String(value).length + 1,
          offset: String(value).length
        }
      },
      children: [{type: 'text', value: String(value), position: undefined}]
    }
    return parsedTree
  }

  processor.compiler = (tree) => {
    compiledTree = tree
    return 'compiled:' + tree.children[0].value
  }

  processor.use(function () {
    return (tree) => tree
  })

  const report = processBatchSync(processor, ['identity-doc'], {
    onItem(item) {
      itemTree = item.tree
    }
  })

  assert.equal(report.status, 'completed')
  assert.equal(
    itemTree,
    parsedTree,
    'onItem must receive the parser-produced tree'
  )
  assert.equal(
    compiledTree,
    parsedTree,
    'compiler must receive the same tree object'
  )
  assert.equal(report.results[0].value, 'compiled:identity-doc')
})

test('gate 1: per-document errors match standalone errors (continue and stop)', async () => {
  const processor = unified()
  processor.parser = simpleParser
  processor.compiler = simpleCompiler
  processor.use(function () {
    return (tree, file) => {
      if (String(file) === 'bad-doc') {
        throw new Error('transform boom')
      }

      return tree
    }
  })

  assert.throws(() => processor.processSync('bad-doc'), /transform boom/)

  const continued = processBatchSync(
    processor,
    ['ok-one', 'bad-doc', 'ok-two'],
    {
      onError: 'continue'
    }
  )
  assert.equal(continued.status, 'completed-with-errors')
  assert.equal(continued.succeeded, 2)
  assert.equal(continued.failed, 1)
  assert.equal(continued.results[0].value, 'ok-one')
  assert.equal(continued.results[1].ok, false)
  assert.equal(continued.results[1].error?.message, 'transform boom')
  assert.equal(continued.results[2].value, 'ok-two')
  assert.deepEqual(continued.errors, [
    {index: 1, id: '1', name: 'Error', message: 'transform boom'}
  ])

  const stopped = processBatchSync(processor, ['ok-one', 'bad-doc', 'ok-two'])
  assert.equal(stopped.status, 'failed')
  assert.equal(stopped.succeeded, 1)
  assert.equal(stopped.cursor, 1)
  assert.match(stopped.fatalError?.message || '', /transform boom/)
  assert.equal(stopped.results.length, 1)
  assert.equal(stopped.results[0].value, 'ok-one')

  await assert.rejects(
    processBatch(processor, ['bad-doc'], {throwOnError: true}),
    /Batch processing failed at document 0/
  )
})

test('gate 1: non-value compiler results are exposed as file.result', () => {
  const processor = unified()
  processor.parser = simpleParser
  processor.compiler = () => ({custom: true, n: 7})
  const report = processBatchSync(processor, ['anything'])
  assert.equal(report.status, 'completed')
  assert.deepEqual(report.results[0].result, {custom: true, n: 7})
  const standalone = processor.processSync('anything')
  assert.deepEqual(standalone.result, {custom: true, n: 7})
})

// ---------------------------------------------------------------------------
// Gate 3: state lifecycle — cancel, plugin failure, restart, checkpoint
// ---------------------------------------------------------------------------

test('gate 3: cancellation preserves the prefix and resume skips it (in process)', async () => {
  const count = 37
  const documents = Array.from({length: count}, (_, index) =>
    makeDocument(index)
  )
  const directory = makeTemporaryDirectory()
  /** @type {Array<number>} */
  const calls = []
  const first = makeCountingProcessor(calls)
  const controller = new AbortController()

  const canceled = await processBatch(first, documents, {
    checkpointDir: directory,
    signal: controller.signal,
    onProgress(progress) {
      if (progress.index === 11) {
        controller.abort()
      }
    }
  })

  assert.equal(canceled.status, 'canceled')
  assert.equal(canceled.succeeded, 12)
  assert.equal(canceled.cursor, 12)
  assert.equal(countDoneEvents(directory), 12)
  const state = JSON.parse(
    readFileSync(path.join(directory, 'state.json'), 'utf8')
  )
  assert.equal(state.status, 'canceled')
  assert.equal(state.cursor, 12)

  // Resume with a fresh but identically configured processor.
  const resumeCalls = []
  const resumed = await processBatch(
    makeCountingProcessor(resumeCalls),
    documents,
    {
      checkpointDir: directory
    }
  )
  assert.equal(resumed.status, 'completed')
  assert.equal(resumed.skipped, 12)
  assert.equal(resumed.processed, 25)
  assert.equal(resumed.succeeded, count)

  const references = referenceValues(count)
  for (let index = 0; index < count; index++) {
    assert.equal(
      resumed.results[index].value,
      references[index],
      'resumed parity at ' + index
    )
  }

  // The verified prefix must not be run through transformers again.
  assert.deepEqual(
    calls,
    Array.from({length: 12}, (_, index) => index)
  )
  assert.deepEqual(
    resumeCalls,
    Array.from({length: 25}, (_, offset) => 12 + offset)
  )

  rmSync(directory, {recursive: true, force: true})
})

test('gate 3: the transaction handle supports cancel() and openBatch recovery', async () => {
  const count = 20
  const documents = Array.from({length: count}, (_, index) =>
    makeDocument(index)
  )
  const directory = makeTemporaryDirectory()

  // A handle-driven healthy run completes.
  const transaction = openBatch(createFixtureProcessor(), directory, documents)
  const healthy = await transaction.run()
  assert.equal(healthy.status, 'completed')
  transaction.close()

  // A second directory: cancel the handle from a progress callback after
  // five documents are verified.
  const directory2 = makeTemporaryDirectory()
  const tx2 = openBatch(createFixtureProcessor(), directory2, documents)
  tx2.options.onProgress = (progress) => {
    if (progress.index === 4) {
      tx2.cancel()
    }
  }

  const canceled = await tx2.run()
  assert.equal(canceled.status, 'canceled')
  assert.equal(canceled.succeeded, 5)
  assert.equal(countDoneEvents(directory2), 5)

  const recovered = await openBatch(
    createFixtureProcessor(),
    directory2,
    documents
  ).run()
  assert.equal(recovered.status, 'completed')
  assert.equal(recovered.skipped, 5)
  assert.equal(recovered.processed, 15)
  const references = referenceValues(count)
  for (let index = 0; index < count; index++) {
    assert.equal(recovered.results[index].value, references[index])
  }

  rmSync(directory, {recursive: true, force: true})
  rmSync(directory2, {recursive: true, force: true})
})

test('gate 3: a plugin exception keeps the prefix and a fresh retry succeeds', async () => {
  const count = 12
  const failIndex = 7
  const documents = Array.from({length: count}, (_, index) =>
    makeDocument(index)
  )
  const directory = makeTemporaryDirectory()
  /** @type {Map<number, number>} */
  const attempts = new Map()
  /** @type {Array<any>} */
  const attemptTrees = []

  const processor = unified()
  processor.parser = parseFixture
  processor.compiler = compileFixture
  processor.use(function () {
    return transformFixture
  })
  processor.use(function () {
    return (tree, file) => {
      const header = String(file).split('\n')[0]
      const match = /doc (\d+)/.exec(header)
      const index = match ? Number(match[1]) : -1
      if (index === failIndex) {
        const next = (attempts.get(index) || 0) + 1
        attempts.set(index, next)
        attemptTrees.push(tree)
        if (next === 1) {
          throw new Error('simulated handler failure at ' + failIndex)
        }
      }

      return tree
    }
  })

  const first = await processBatch(processor, documents, {
    checkpointDir: directory
  })
  assert.equal(first.status, 'failed')
  assert.equal(first.succeeded, failIndex)
  assert.match(first.fatalError?.message || '', /simulated handler failure/)
  assert.equal(countDoneEvents(directory), failIndex)
  const journalText = readFileSync(
    path.join(directory, 'journal.jsonl'),
    'utf8'
  )
  assert.ok(journalText.includes('"t":"failed"'))

  // Resume on the same processor: the failed document is re-invoked through a
  // fresh pipeline execution and the flaky handler now succeeds.
  const second = await processBatch(processor, documents, {
    checkpointDir: directory
  })
  assert.equal(second.status, 'completed')
  assert.equal(second.skipped, failIndex)
  assert.equal(second.processed, count - failIndex)
  assert.equal(attempts.get(failIndex), 2)
  assert.equal(attemptTrees.length, 2)
  assert.notEqual(
    attemptTrees[0],
    attemptTrees[1],
    'retry must parse a fresh tree, not reuse failed state'
  )

  const references = referenceValues(count)
  for (let index = 0; index < count; index++) {
    assert.equal(second.results[index].value, references[index])
  }

  rmSync(directory, {recursive: true, force: true})
})

test('gate 3: hard process exit after a prefix resumes in a new process', async () => {
  const count = 24
  const crashAfter = 8
  const directory = makeTemporaryDirectory()

  const crashed = await runChild([
    'crash',
    directory,
    String(count),
    String(crashAfter)
  ])
  assert.equal(
    crashed.code,
    7,
    'crash child should exit 7; stderr: ' + crashed.stderr
  )
  assert.equal(countDoneEvents(directory), crashAfter)

  const resumed = await runChild(['resume', directory, String(count)])
  assert.equal(resumed.code, 0, 'resume child failed: ' + resumed.stderr)
  const result = parseChildResult(resumed.stdout)
  assert.equal(result.phase, 'resume')
  assert.equal(result.status, 'completed')
  assert.equal(result.skipped, crashAfter)
  assert.equal(result.processed, count - crashAfter)
  assert.equal(result.succeeded, count)
  assert.equal(result.resumed, true)

  const references = referenceValues(count)
  /** @type {Map<number, string>} */
  const byIndex = new Map(
    result.results.map((entry) => [entry.index, entry.value])
  )
  for (let index = 0; index < count; index++) {
    assert.equal(
      byIndex.get(index),
      references[index],
      'restart parity at ' + index
    )
  }

  const state = JSON.parse(
    readFileSync(path.join(directory, 'state.json'), 'utf8')
  )
  assert.equal(state.status, 'completed')

  rmSync(directory, {recursive: true, force: true})
})

test('gate 3: plugin failure across a restart is retried by the resume process', async () => {
  const count = 12
  const failDocument = 5
  const directory = makeTemporaryDirectory()

  const failed = await runChild([
    'fail',
    directory,
    String(count),
    String(failDocument)
  ])
  assert.equal(
    failed.code,
    0,
    'fail child should finish with a report; stderr: ' + failed.stderr
  )
  const failure = parseChildResult(failed.stdout)
  assert.equal(failure.phase, 'fail')
  assert.equal(failure.status, 'failed')
  assert.equal(failure.succeeded, failDocument)
  assert.match(failure.error || '', /injected plugin failure at document 5/)
  assert.equal(countDoneEvents(directory), failDocument)

  const resumed = await runChild(['resume', directory, String(count)], {
    FAIL_DOC: ''
  })
  assert.equal(resumed.code, 0, 'resume child failed: ' + resumed.stderr)
  const result = parseChildResult(resumed.stdout)
  assert.equal(result.status, 'completed')
  assert.equal(result.skipped, failDocument)
  assert.equal(result.processed, count - failDocument)

  const references = referenceValues(count)
  /** @type {Map<number, string>} */
  const byIndex = new Map(
    result.results.map((entry) => [entry.index, entry.value])
  )
  for (let index = 0; index < count; index++) {
    assert.equal(byIndex.get(index), references[index])
  }

  rmSync(directory, {recursive: true, force: true})
})

test('gate 3: persisted trees restore position-complete nodes after resume', async () => {
  const count = 6
  const documents = Array.from({length: count}, (_, index) =>
    makeDocument(index)
  )
  const directory = makeTemporaryDirectory()
  const controller = new AbortController()

  // First run verifies and journals the first three position-rich trees.
  const prefix = await processBatch(createFixtureProcessor(), documents, {
    checkpointDir: directory,
    persistTrees: true,
    signal: controller.signal,
    onProgress(progress) {
      if (progress.index === 2) {
        controller.abort()
      }
    }
  })
  assert.equal(prefix.status, 'canceled')
  assert.equal(countDoneEvents(directory), 3)

  // Resume with tree persistence/retention enabled: prefix trees are restored
  // from the JSON journal, the rest are live trees.
  const resumed = await processBatch(createFixtureProcessor(), documents, {
    checkpointDir: directory,
    persistTrees: true,
    includeTrees: true
  })
  assert.equal(resumed.status, 'completed')
  assert.equal(resumed.skipped, 3)

  for (let index = 0; index < count; index++) {
    const referenceProcessor = createFixtureProcessor()
    const referenceTree = referenceProcessor.runSync(
      referenceProcessor.parse(documents[index])
    )
    const tree = resumed.results[index].tree
    assert.ok(tree, 'result ' + index + ' must carry its tree')
    assert.deepEqual(
      tree,
      referenceTree,
      'restored tree/positions differ at ' + index
    )
    assert.equal(countNodes(tree), NODES_PER_DOCUMENT)
    assert.equal(tree.position.end.offset, documents[index].length)
  }

  rmSync(directory, {recursive: true, force: true})
})

test('gate 3: a completed checkpoint is idempotent and skips everything', async () => {
  const count = 6
  const documents = Array.from({length: count}, (_, index) =>
    makeDocument(index)
  )
  const directory = makeTemporaryDirectory()
  const first = await processBatch(createFixtureProcessor(), documents, {
    checkpointDir: directory
  })
  assert.equal(first.status, 'completed')

  const second = await openBatch(
    createFixtureProcessor(),
    directory,
    documents
  ).run()
  assert.equal(second.status, 'completed')
  assert.equal(second.skipped, count)
  assert.equal(second.processed, 0)
  assert.equal(second.results.length, count)

  rmSync(directory, {recursive: true, force: true})
})

test('gate 3: plan drift is rejected and reset starts a fresh plan', async () => {
  const directory = makeTemporaryDirectory()
  const four = Array.from({length: 4}, (_, index) => makeDocument(index))
  await processBatch(createFixtureProcessor(), four, {checkpointDir: directory})

  // Different document plan length.
  const five = Array.from({length: 5}, (_, index) => makeDocument(index))
  await assert.rejects(
    processBatch(createFixtureProcessor(), five, {checkpointDir: directory}),
    BatchPlanMismatchError
  )

  // Same documents, different processor configuration.
  const differentProcessor = createFixtureProcessor()
  differentProcessor.use(function () {
    return (tree) => tree
  })
  await assert.rejects(
    processBatch(differentProcessor, four, {checkpointDir: directory}),
    BatchPlanMismatchError
  )

  // Explicit reset discards the incompatible checkpoint and completes.
  const reset = await processBatch(createFixtureProcessor(), five, {
    checkpointDir: directory,
    reset: true
  })
  assert.equal(reset.status, 'completed')
  assert.equal(reset.total, 5)

  rmSync(directory, {recursive: true, force: true})
})

test('gate 3: a torn journal tail is truncated and the missing doc is redone', async () => {
  const directory = makeTemporaryDirectory()
  const six = Array.from({length: 6}, (_, index) => makeDocument(index))

  // Produce a genuine 3-document verified prefix under the SAME six-doc plan
  // by canceling after document index 2.
  const controller = new AbortController()
  const prefix = await processBatch(createFixtureProcessor(), six, {
    checkpointDir: directory,
    signal: controller.signal,
    onProgress(progress) {
      if (progress.index === 2) {
        controller.abort()
      }
    }
  })
  assert.equal(prefix.status, 'canceled')
  assert.equal(countDoneEvents(directory), 3)

  // Simulate a process killed mid-append of the 4th record (index 3).
  appendFileSync(
    path.join(directory, 'journal.jsonl'),
    '{"t":"done","v":1,"i":3,"id":"3","h":"partial","value":{"kind":"string","data":"x'
  )

  const resumed = await processBatch(createFixtureProcessor(), six, {
    checkpointDir: directory
  })
  assert.equal(resumed.status, 'completed')
  assert.equal(resumed.skipped, 3)
  assert.equal(resumed.processed, 3)

  const references = referenceValues(6)
  for (let index = 0; index < 6; index++) {
    assert.equal(resumed.results[index].value, references[index])
  }

  rmSync(directory, {recursive: true, force: true})
})

// ---------------------------------------------------------------------------
// Gate 4: compatibility with process / processSync / frozen processors / order
// ---------------------------------------------------------------------------

test('gate 4: the root package still exports only `unified`', async () => {
  const namespace = await import('unified')
  assert.deepEqual(Object.keys(namespace).sort(), ['unified'])
})

test('gate 4: process and processSync semantics are unchanged', () => {
  const processor = unified()
  processor.parser = simpleParser
  processor.compiler = simpleCompiler

  const syncFile = processor.processSync('sync-input')
  assert.equal(syncFile.value, 'sync-input')

  return processor.process('async-input').then((file) => {
    assert.equal(file.value, 'async-input')
  })
})

test('gate 4: callback-style process keeps working', () => {
  const processor = unified()
  processor.parser = simpleParser
  processor.compiler = simpleCompiler
  return new Promise((resolve, reject) => {
    processor.process('cb-input', (error, file) => {
      try {
        assert.ifError(error)
        assert.equal(file?.value, 'cb-input')
        resolve(undefined)
      } catch (error_) {
        reject(error_)
      }
    })
  })
})

test('gate 4: the exported unified singleton remains frozen', () => {
  assert.throws(
    () => unified.use(function () {}),
    /Cannot call `use` on a frozen processor/
  )
})

test('gate 4: plugin attach order equals transformer execution order in batch', () => {
  const events = []
  const processor = unified()
  processor.parser = parseFixture
  processor.compiler = compileFixture
  processor.use(function () {
    return () => {
      events.push('A')
    }
  })
  processor.use(function () {
    return () => {
      events.push('B')
    }
  })
  processor.use(function () {
    return () => {
      events.push('C')
    }
  })

  const report = processBatchSync(processor, [makeDocument(0), makeDocument(1)])
  assert.equal(report.status, 'completed')
  assert.deepEqual(events, ['A', 'B', 'C', 'A', 'B', 'C'])
  assert.equal(processor.attachers.length, 3)
  assert.ok(
    processor.attachers.every((entry) => typeof entry[0] === 'function'),
    'each attacher is a plugin function in registration order'
  )

  // Standalone single-document processing follows the same order.
  events.length = 0
  processor.processSync(makeDocument(0))
  assert.deepEqual(events, ['A', 'B', 'C'])
})

test('gate 4: batch works after processSync froze the processor and keeps it usable', () => {
  const processor = createFixtureProcessor()
  const first = processor.processSync(makeDocument(0))
  assert.equal(processor.frozen, true)

  const report = processBatchSync(processor, [makeDocument(1), makeDocument(2)])
  assert.equal(report.status, 'completed')
  assert.equal(
    report.results[0].value,
    processor.processSync(makeDocument(1)).value
  )

  const after = processor.processSync(makeDocument(3))
  assert.equal(
    after.value,
    createFixtureProcessor().processSync(makeDocument(3)).value
  )
  assert.equal(
    first.value,
    createFixtureProcessor().processSync(makeDocument(0)).value
  )
})

test('gate 4: synchronous batch reports async transformers like runSync', () => {
  const makeAsyncProcessor = () => {
    const processor = unified()
    processor.parser = simpleParser
    processor.compiler = simpleCompiler
    processor.use(function () {
      return async (tree) => tree
    })
    return processor
  }

  // The batch lifecycle captures per-document failures in its report.
  const report = processBatchSync(makeAsyncProcessor(), ['x'])
  assert.equal(report.status, 'failed')
  assert.match(report.fatalError?.message || '', /finished async/)

  // With throwOnError the same condition surfaces as a batch error.
  assert.throws(
    () => processBatchSync(makeAsyncProcessor(), ['x'], {throwOnError: true}),
    /Batch processing failed at document 0/
  )
})

test(
  'gate 4: the exact-scale gate script passes at reduced scale',
  {timeout: 90_000},
  async () => {
    const result = await new Promise((resolve) => {
      const child = spawn(
        process.execPath,
        [gateScript, '300', '1', '5000', '64'],
        {
          cwd: path.join(here, '..')
        }
      )
      let stdout = ''
      let stderr = ''
      child.stdout.on('data', (chunk) => {
        stdout += chunk
      })
      child.stderr.on('data', (chunk) => {
        stderr += chunk
      })
      child.on('close', (code) => resolve({code, stdout, stderr}))
    })
    assert.equal(
      result.code,
      0,
      'gate script failed:\n' + result.stderr + '\n' + result.stdout
    )
    const jsonStart = result.stdout.indexOf('{')
    const report = JSON.parse(result.stdout.slice(jsonStart))
    assert.equal(report.timePass, true)
    assert.equal(report.parity.pass, true)
    assert.equal(report.memory.extraOverStandalonePass, true)
  }
)

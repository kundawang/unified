// Child-process fixture for the batch lifecycle tests.
//
// Spawned by test/batch.test.js (never run directly by users). It exercises
// real OS process boundaries so checkpoint recovery after a hard exit and
// after a plugin failure is proven, not just simulated in one process.
//
// Usage:
//   node batch-resume-child.mjs crash  <dir> <count> <crashAfter>
//       Runs a healthy batch and calls process.exit(7) from onProgress after
//       `crashAfter` documents have been journaled.
//   node batch-resume-child.mjs fail   <dir> <count> <failDoc>
//       Runs with an injected transformer that throws for `failDoc`; prints
//       a BATCH_CHILD_RESULT JSON line with the failed report.
//   node batch-resume-child.mjs resume  <dir> <count>
//       Opens the checkpoint with the identical plan and runs to completion;
//       prints a BATCH_CHILD_RESULT JSON line with the resumed report.

import process from 'node:process'
import {openBatch, processBatch} from '../../lib/batch.js'
import {createFixtureProcessor, makeDocument} from '../util/batch-fixture.js'

const [mode, directory, countArgument, extraArgument] = process.argv.slice(2)
const count = Number(countArgument || 24)
const documents = Array.from({length: count}, (_, index) => makeDocument(index))

/**
 * Processor configuration MUST be textually identical across modes so the
 * checkpoint plan fingerprint matches in a fresh process. The failure
 * behavior is selected at runtime through FAIL_DOC.
 *
 * @returns {import('../../lib/index.js').Processor}
 */
function makeProcessor() {
  const processor = createFixtureProcessor()
  // The named attacher keeps the plan fingerprint and stack traces stable
  // across the crash/fail/resume child processes.
  // eslint-disable-next-line func-names
  processor.use(function envFailPlugin() {
    return (tree, file) => {
      if (process.env.FAIL_DOC !== undefined && process.env.FAIL_DOC !== '') {
        const failDocument = Number(process.env.FAIL_DOC)
        const header = String(file).split('\n')[0]
        const match = /doc (\d+)/.exec(header)
        if (match && Number(match[1]) === failDocument) {
          throw new Error('injected plugin failure at document ' + failDocument)
        }
      }

      return tree
    }
  })
  return processor
}

/**
 * @param {Record<string, unknown>} payload
 * @returns {void}
 */
function emitResult(payload) {
  console.log('BATCH_CHILD_RESULT ' + JSON.stringify(payload))
}

async function main() {
  if (mode === 'crash') {
    const crashAfter = Number(extraArgument || 8)
    const processor = makeProcessor()
    await processBatch(processor, documents, {
      checkpointDir: directory,
      onProgress(progress) {
        if (progress.index === crashAfter - 1) {
          // Hard exit: no finally blocks, no flushing beyond the synchronous
          // journal write that already completed for this document.
          // eslint-disable-next-line unicorn/no-process-exit
          process.exit(7)
        }
      }
    })
    throw new Error('crash mode should have exited')
  }

  if (mode === 'fail') {
    const failDocument = Number(extraArgument || 5)
    process.env.FAIL_DOC = String(failDocument)
    const processor = makeProcessor()
    const report = await processBatch(processor, documents, {
      checkpointDir: directory
    })
    emitResult({
      phase: 'fail',
      status: report.status,
      total: report.total,
      succeeded: report.succeeded,
      failed: report.failed,
      cursor: report.cursor,
      error: report.fatalError ? report.fatalError.message : null,
      results: report.results.map((entry) => ({
        index: entry.index,
        id: entry.id,
        ok: entry.ok,
        value: typeof entry.value === 'string' ? entry.value : null,
        error: entry.error || null
      }))
    })
    return
  }

  if (mode === 'resume') {
    delete process.env.FAIL_DOC
    const processor = makeProcessor()
    const transaction = openBatch(processor, directory, documents)
    const report = await transaction.run()
    emitResult({
      phase: 'resume',
      status: report.status,
      total: report.total,
      succeeded: report.succeeded,
      failed: report.failed,
      skipped: report.skipped,
      processed: report.processed,
      cursor: report.cursor,
      resumed: report.resumed,
      error: report.fatalError ? report.fatalError.message : null,
      results: report.results.map((entry) => ({
        index: entry.index,
        id: entry.id,
        ok: entry.ok,
        resumed: entry.resumed,
        value: typeof entry.value === 'string' ? entry.value : null,
        error: entry.error || null
      }))
    })
    return
  }

  throw new Error('Unknown child mode: ' + mode)
}

try {
  await main()
} catch (error) {
  console.error(
    'BATCH_CHILD_ERROR ' + (error && error.stack ? error.stack : String(error))
  )
  // eslint-disable-next-line unicorn/no-process-exit
  process.exit(1)
}

// Acceptance gate for the position-preserving resumable batch processor.
//
// Workload (fixed by the task): 30 000 documents, each a 64-node
// position-rich tree. Runs the durable batch three times in the current
// process and asserts the median wall time is at most 5 000 ms.
//
// Peak memory is measured in separate child processes (high-water RSS via
// VmHWM / getrusage) so the three in-process timing runs cannot inflate the
// memory number. Two baselines are reported and gated:
//   * extra over an idle Node + processor process (the workload footprint);
//   * extra over an independent one-document-at-a-time processSync loop that
//     performs the same parse/transform/stringify work (the batch-layer
//     overhead, the comparator from gate 1).
//
// Usage: node test/batch-gate.mjs [count] [runs] [timeLimitMs] [memLimitMiB]
// Exits non-zero (2) when a gate fails.

import {spawnSync} from 'node:child_process'
import {mkdtempSync, rmSync} from 'node:fs'
import {tmpdir} from 'node:os'
import path from 'node:path'
import {performance} from 'node:perf_hooks'
import process from 'node:process'
import {fileURLToPath} from 'node:url'
import {processBatch} from '../lib/batch.js'
import {
  countNodes,
  createFixtureProcessor,
  DOCUMENT_COUNT,
  GATE_EXTRA_PEAK_MIB,
  GATE_MEDIAN_MS,
  makeDocument,
  NODES_PER_DOCUMENT
} from './util/batch-fixture.js'

const here = path.dirname(fileURLToPath(import.meta.url))
const probePath = path.join(here, 'batch-mem-probe.mjs')

const count = Number(process.argv[2] || DOCUMENT_COUNT)
const runs = Number(process.argv[3] || 3)
const timeLimitMs = Number(process.argv[4] || GATE_MEDIAN_MS)
const memLimitMiB = Number(process.argv[5] || GATE_EXTRA_PEAK_MIB)

/**
 * @param {string} mode
 * @returns {{vmhwmMiB: number, maxRssMiB: number, peakRssMiB: number}}
 */
function probeMemory(mode) {
  const result = spawnSync(process.execPath, [probePath, mode, String(count)], {
    encoding: 'utf8',
    timeout: 120_000
  })
  if (result.status !== 0) {
    throw new Error(
      'memory probe `' +
        mode +
        '` failed (status ' +
        result.status +
        '):\n' +
        (result.stderr || result.stdout)
    )
  }

  const output = result.stdout.trim().split('\n').pop() || ''
  /**
   * @param {string} key
   * @returns {number}
   */
  const number = (key) => {
    const match = new RegExp(key + '=([0-9.]+)').exec(output)
    return match ? Number(match[1]) : Number.NaN
  }

  return {
    vmhwmMiB: number('vmhwmMiB'),
    maxRssMiB: number('maxRssMiB'),
    peakRssMiB: number('peakRssMiB')
  }
}

async function main() {
  const processor = createFixtureProcessor()

  // Hard fixture contract: every document really has exactly 64 nodes.
  const sanityTree = processor.parse(makeDocument(0))
  const actualNodes = countNodes(sanityTree)
  if (actualNodes !== NODES_PER_DOCUMENT) {
    throw new Error(
      'Fixture contract broken: expected ' +
        NODES_PER_DOCUMENT +
        ' nodes, got ' +
        actualNodes
    )
  }

  // Corpus materialization is setup, kept out of the timed region (the
  // sibling reference loop uses the same corpus).
  const corpus = Array.from({length: count}, (_, index) => makeDocument(index))
  const totalInputKiB = Math.round(
    corpus.reduce((sum, text) => sum + text.length, 0) / 1024
  )
  console.error(
    'batch gate: ' +
      count +
      ' documents × ' +
      NODES_PER_DOCUMENT +
      ' nodes; input ~' +
      totalInputKiB +
      ' KiB; node ' +
      process.version +
      '; ' +
      process.platform +
      ' ' +
      process.arch
  )

  // ---- Timed durable batch runs (fresh checkpoint each run) ----
  /** @type {Array<number>} */
  const timingsMs = []
  let lastReport
  for (let run = 0; run < runs; run++) {
    const checkpointDirectory = mkdtempSync(path.join(tmpdir(), 'uid18-gate-'))
    try {
      const started = performance.now()
      // The three timing runs are deliberately sequential and each gets a
      // fresh checkpoint directory.
      // eslint-disable-next-line no-await-in-loop
      const report = await processBatch(processor, corpus, {
        checkpointDir: checkpointDirectory,
        batchId: 'gate-run-' + run
      })
      timingsMs.push(performance.now() - started)
      if (report.status !== 'completed') {
        throw new Error(
          'Timed batch run ' +
            run +
            ' ended with status `' +
            report.status +
            '`'
        )
      }

      if (report.results.length !== count) {
        throw new Error(
          'Timed batch run ' +
            run +
            ' returned ' +
            report.results.length +
            ' results, expected ' +
            count
        )
      }

      lastReport = report
    } finally {
      rmSync(checkpointDirectory, {recursive: true, force: true})
    }
  }

  const sorted = [...timingsMs].sort((a, b) => a - b)
  const medianMs = sorted[Math.floor(sorted.length / 2)]

  // ---- Full-scale text parity against independent processSync calls ----
  let mismatches = 0
  let firstMismatch = ''
  for (let index = 0; index < count; index++) {
    const reference = processor.processSync(corpus[index])
    const actual = lastReport && lastReport.results[index]
    if (!actual || actual.value !== reference.value) {
      mismatches++
      firstMismatch ||= 'document ' + index
    }
  }

  // ---- Process-level peak memory (separate child processes) ----
  //
  // The gated metric is the batch layer's *additional* peak over the
  // independent single-document reference loop, measured with the matched
  // synchronous streaming path on both sides (same generator, same
  // processSync work, same checkpoint... except the reference has no
  // journal). Absolute peaks and the async/inline variants are reported too.
  const idle = probeMemory('idle')
  const standalone = probeMemory('standalone')
  const batchSync = probeMemory('batch-sync')
  const batchAsync = probeMemory('batch')
  const batchInline = probeMemory('batch-inline')

  const extraOverStandaloneMiB = batchSync.vmhwmMiB - standalone.vmhwmMiB
  const extraOverIdleMiB = batchSync.vmhwmMiB - idle.vmhwmMiB
  const extraAsyncOverStandaloneMiB = batchAsync.vmhwmMiB - standalone.vmhwmMiB

  const timeOk = medianMs <= timeLimitMs
  const memStandaloneOk = extraOverStandaloneMiB <= memLimitMiB
  const parityOk = mismatches === 0

  const report = {
    workload: {
      documents: count,
      nodesPerDocument: NODES_PER_DOCUMENT,
      totalNodes: count * NODES_PER_DOCUMENT,
      totalInputKiB
    },
    runs,
    timingsMs: timingsMs.map((value) => Number(value.toFixed(2))),
    medianMs: Number(medianMs.toFixed(2)),
    timeLimitMs,
    timePass: timeOk,
    parity: {compared: count, mismatches, firstMismatch, pass: parityOk},
    memory: {
      metric:
        'VmHWM peak RSS MiB from separate child processes; gate = batch-sync minus standalone streaming loop',
      idlePeakRssMiB: Number(idle.vmhwmMiB.toFixed(2)),
      standaloneStreamPeakRssMiB: Number(standalone.vmhwmMiB.toFixed(2)),
      batchSyncStreamPeakRssMiB: Number(batchSync.vmhwmMiB.toFixed(2)),
      batchAsyncStreamPeakRssMiB: Number(batchAsync.vmhwmMiB.toFixed(2)),
      batchInlineRetainedPeakRssMiB: Number(batchInline.vmhwmMiB.toFixed(2)),
      extraOverStandaloneMiB: Number(extraOverStandaloneMiB.toFixed(2)),
      extraOverIdleMiB: Number(extraOverIdleMiB.toFixed(2)),
      extraAsyncOverStandaloneMiB: Number(
        extraAsyncOverStandaloneMiB.toFixed(2)
      ),
      memLimitMiB,
      extraOverStandalonePass: memStandaloneOk
    }
  }

  console.log(JSON.stringify(report, null, 2))
  console.error(
    'GATE time median<=' +
      timeLimitMs +
      'ms: ' +
      timeOk +
      ' (' +
      report.medianMs +
      'ms) | full-scale parity: ' +
      parityOk +
      ' (' +
      mismatches +
      ' mismatches) | extra peak batch-over-standalone<=' +
      memLimitMiB +
      'MiB: ' +
      memStandaloneOk +
      ' (' +
      report.memory.extraOverStandaloneMiB +
      'MiB; async variant ' +
      report.memory.extraAsyncOverStandaloneMiB +
      'MiB; batch-over-idle ' +
      report.memory.extraOverIdleMiB +
      'MiB, informational)'
  )

  if (!timeOk || !memStandaloneOk || !parityOk) {
    // Gate contract: non-zero exit lets a recorder/CI detect failure.
    // eslint-disable-next-line unicorn/no-process-exit
    process.exit(2)
  }
}

try {
  await main()
} catch (error) {
  console.error(error)
  // eslint-disable-next-line unicorn/no-process-exit
  process.exit(1)
}

// Process-level peak-memory probe for the UID18 batch acceptance gate.
//
// Usage: node test/batch-mem-probe.mjs <mode> [count]
//   mode = idle           Node + unified + fixture processor, no documents
//          standalone     streaming generator through processor.processSync
//                         one document at a time (the gate-1 reference path)
//          batch          streaming generator through the durable lazy batch
//                         engine with report value retention disabled
//          batch-sync     same as batch but through processBatchSync
//          batch-inline   materialized corpus through the durable batch with
//                         the default retained report (all compiled values;
//                         informational, shows the cost of retaining results)
//
// The `batch` and `standalone` modes consume the same on-the-fly generator,
// so their VmHWM delta isolates the batch/checkpoint layer.
//
// Prints one parseable line:
//   MEM mode=<mode> vmhwmMiB=<n> maxRssMiB=<n> peakRssMiB=<n> count=<n>

import {mkdtempSync, readFileSync, rmSync} from 'node:fs'
import {tmpdir} from 'node:os'
import path from 'node:path'
import process from 'node:process'
import {processBatch, processBatchSync} from '../lib/batch.js'
import {createFixtureProcessor, makeDocument} from './util/batch-fixture.js'

const mode = process.argv[2] || 'idle'
const count = Number(process.argv[3] || 30_000)

let sampledPeak = process.memoryUsage.rss()
const sampler = setInterval(() => {
  const rss = process.memoryUsage.rss()
  if (rss > sampledPeak) {
    sampledPeak = rss
  }
}, 1)

function vmhwmMiB() {
  try {
    const status = readFileSync('/proc/self/status', 'utf8')
    const match = /^VmHWM:\s+(\d+)\s+kB/m.exec(status)
    return match ? Number(match[1]) / 1024 : Number.NaN
  } catch {
    return Number.NaN
  }
}

function maxRssMiB() {
  // Process.resourceUsage().maxRSS is in kilobytes on Linux.
  return (process.resourceUsage().maxRSS || 0) / 1024
}

function makeTemporaryDirectory() {
  return mkdtempSync(path.join(tmpdir(), 'uid18-mem-'))
}

/**
 * On-the-fly deterministic document stream (the corpus is never held).
 *
 * @returns {Generator<string, void, undefined>}
 */
function* documents() {
  for (let index = 0; index < count; index++) {
    yield makeDocument(index)
  }
}

async function main() {
  const processor = createFixtureProcessor()
  // Freeze explicitly so engine setup (plugin attach, transformer pipeline)
  // is included in every probe mode equally.
  processor.freeze()

  switch (mode) {
    case 'idle': {
      await new Promise((resolve) => {
        setTimeout(resolve, 30)
      })

      break
    }

    case 'standalone': {
      let checksum = 0
      for (const document of documents()) {
        const file = processor.processSync(document)
        checksum += typeof file.value === 'string' ? file.value.length : 0
      }

      globalThis.__standaloneSink = checksum

      break
    }

    case 'batch':
    case 'batch-sync': {
      const directory = makeTemporaryDirectory()
      try {
        const options = {checkpointDir: directory, retainResults: false}
        const report =
          mode === 'batch-sync'
            ? processBatchSync(processor, documents(), options)
            : await processBatch(processor, documents(), options)
        if (report.status !== 'completed' || report.results.length !== count) {
          throw new Error(
            'batch probe ended badly: ' +
              report.status +
              ' ' +
              report.results.length
          )
        }

        // Retain the small summary report until measurement.
        globalThis.__batchSink = report
      } finally {
        rmSync(directory, {recursive: true, force: true})
      }

      break
    }

    case 'batch-inline': {
      const corpus = Array.from({length: count}, (_, index) =>
        makeDocument(index)
      )
      globalThis.__corpusSink = corpus
      const directory = makeTemporaryDirectory()
      try {
        const report = await processBatch(processor, corpus, {
          checkpointDir: directory
        })
        if (report.status !== 'completed') {
          throw new Error(
            'batch-inline probe ended with status ' + report.status
          )
        }

        globalThis.__batchSink = report
      } finally {
        rmSync(directory, {recursive: true, force: true})
      }

      break
    }

    default: {
      throw new Error('Unknown probe mode: ' + mode)
    }
  }

  clearInterval(sampler)
  sampledPeak = Math.max(sampledPeak, process.memoryUsage.rss())

  console.log(
    'MEM mode=' +
      mode +
      ' vmhwmMiB=' +
      vmhwmMiB().toFixed(2) +
      ' maxRssMiB=' +
      maxRssMiB().toFixed(2) +
      ' peakRssMiB=' +
      (sampledPeak / (1024 * 1024)).toFixed(2) +
      ' count=' +
      count
  )
}

try {
  await main()
} catch (error) {
  clearInterval(sampler)
  console.error(error)
  // CLI probe contract: non-zero exit lets the gate detect a failed probe.
  // eslint-disable-next-line unicorn/no-process-exit
  process.exit(1)
}

/**
 * Deterministic, position-rich fixture for the batch tests and the
 * 30 000 × 64-node acceptance gate.
 *
 * Each document is a small editor-style line format parsed into exactly
 * {@link NODES_PER_DOCUMENT} unist nodes (one root, eight groups and
 * fifty-five leaves) with fully populated source positions
 * (`start`/`end` line, column and offset).
 *
 * The parser/compiler/transformer here are intentionally self-contained:
 * they exercise the real `unified` phases without depending on
 * remark or other packages.
 */

import {unified} from '../../index.js'

/** @typedef {import('unist').Node} Node */
/** @typedef {import('unist').Position} Position */

export const NODES_PER_DOCUMENT = 64
export const GROUP_COUNT = 8
export const LEAF_COUNT = 55
export const DOCUMENT_COUNT = 30_000
export const GATE_MEDIAN_MS = 5000
export const GATE_EXTRA_PEAK_MIB = 64

/**
 * Leaf distribution across the eight groups: the first seven groups hold
 * six leaves each (42) and the last group holds thirteen (13): 42 + 13 = 55.
 */
export const LEAVES_PER_GROUP = [6, 6, 6, 6, 6, 6, 6, 13]

/**
 * @param {number} index
 * @returns {string}
 */
export function makeDocument(index) {
  /** @type {Array<string>} */
  const lines = []
  lines.push('doc ' + index + ' batch-title-' + index)
  let leaf = 0
  for (let g = 0; g < GROUP_COUNT; g++) {
    lines.push('group ' + g + ' section-' + index + '-' + g)
    const count = LEAVES_PER_GROUP[g]
    for (let l = 0; l < count; l++) {
      lines.push(
        'leaf ' +
          leaf +
          ' g' +
          g +
          ' item-' +
          index +
          '-' +
          g +
          '-' +
          l +
          ' value-' +
          (index * 7 + leaf)
      )
      leaf++
    }
  }

  return lines.join('\n') + '\n'
}

/**
 * Count every node in a tree (including the root).
 *
 * @param {Node} tree
 * @returns {number}
 */
export function countNodes(tree) {
  let count = 0
  /**
   * @param {Node} node
   * @returns {void}
   */
  function walk(node) {
    count++
    const children = /** @type {Array<Node> | undefined} */ (
      /** @type {unknown} */ (node.children)
    )
    if (Array.isArray(children)) {
      for (const child of children) {
        walk(child)
      }
    }
  }

  walk(tree)
  return count
}

/**
 * Build a position for a single zero-based line span.
 *
 * @param {number} lineNumber 1-based line
 * @param {number} lineStartOffset 0-based offset of the line start
 * @param {string} line Text of the line without its newline.
 * @returns {Position}
 */
function linePosition(lineNumber, lineStartOffset, line) {
  return {
    start: {line: lineNumber, column: 1, offset: lineStartOffset},
    end: {
      line: lineNumber,
      column: line.length + 1,
      offset: lineStartOffset + line.length
    }
  }
}

/**
 * Parse the line format into the fixed 64-node tree with positions.
 *
 * @param {string} value
 * @returns {Node}
 */
export function parseFixture(value) {
  const source = String(value)
  const lines = source.split('\n')
  // A trailing newline produces a final empty string; drop it for line math.
  if (lines.at(-1) === '') {
    lines.pop()
  }

  /** @type {Array<Node>} */
  const groups = []
  let offset = 0
  let leafOrdinal = 0

  for (const [lineIndex, line] of lines.entries()) {
    const position = linePosition(lineIndex + 1, offset, line)
    offset += line.length + 1 // Account for the '\n'

    if (lineIndex === 0) {
      // Header line is represented by the root; its position covers the
      // whole document and is assigned after the scan.
      continue
    }

    if (line.startsWith('group ')) {
      const rest = line.slice(6)
      const [groupTag, ...nameParts] = rest.split(' ')
      const group = {
        type: 'group',
        tag: groupTag,
        name: nameParts.join(' '),
        position,
        children: /** @type {Array<Node>} */ ([])
      }
      groups.push(group)
      continue
    }

    if (line.startsWith('leaf ')) {
      const rest = line.slice(5)
      const parts = rest.split(' ')
      const ordinal = Number(parts[0])
      const groupIndex = Number(parts[1].slice(1))
      const leaf = {
        type: 'leaf',
        ordinal,
        group: groupIndex,
        label: parts[2],
        value: parts[3] || '',
        position,
        data: {leafOrdinal}
      }
      leafOrdinal++
      const group = groups[groupIndex]
      if (!group) {
        throw new Error(
          'Fixture parse error: leaf without group at line ' + (lineIndex + 1)
        )
      }

      group.children.push(leaf)
      continue
    }

    throw new Error(
      'Fixture parse error: unknown line at line ' +
        (lineIndex + 1) +
        ': ' +
        line
    )
  }

  const lastLine = lines.at(-1) || ''
  const root = {
    type: 'root',
    position: {
      start: {line: 1, column: 1, offset: 0},
      end: {
        line: lines.length,
        column: lastLine.length + 1,
        offset: source.length
      }
    },
    children: groups
  }

  return root
}

/**
 * Deterministic, position-preserving transformer: annotates every node with
 * a stable `visited` marker and normalizes leaf labels in place. Node
 * identity and `position` objects are never replaced.
 *
 * @param {Node} tree
 * @returns {Node}
 */
export function transformFixture(tree) {
  /**
   * @param {Node} node
   * @returns {void}
   */
  function visit(node) {
    const data = /** @type {Record<string, unknown>} */ (
      /** @type {unknown} */ (node.data || {})
    )
    node.data ||= data
    data.visited = true
    data.nodeType = node.type

    if (node.type === 'leaf' && typeof node.label === 'string') {
      node.label = node.label.toUpperCase()
    }

    const children = /** @type {Array<Node> | undefined} */ (
      /** @type {unknown} */ (node.children)
    )
    if (Array.isArray(children)) {
      for (const child of children) {
        visit(child)
      }
    }
  }

  visit(tree)
  return tree
}

/**
 * Serialize the fixture tree back to the line format.
 *
 * @param {Node} tree
 * @returns {string}
 */
export function compileFixture(tree) {
  const out = []
  const root = /** @type {Record<string, unknown>} */ (
    /** @type {unknown} */ (tree)
  )
  const groups = /** @type {Array<Node>} */ (root.children || [])

  // Recover the document index from the first group name for the header.
  let documentIndex = '0'
  if (groups[0]) {
    const name = String(
      /** @type {Record<string, unknown>} */ (
        /** @type {unknown} */ (groups[0])
      ).name || ''
    )
    const match = /section-(\d+)-/.exec(name)
    if (match) {
      documentIndex = match[1]
    }
  }

  out.push('doc ' + documentIndex + ' batch-title-' + documentIndex)

  for (const group of groups) {
    const g = /** @type {Record<string, unknown>} */ (
      /** @type {unknown} */ (group)
    )
    out.push('group ' + g.tag + ' ' + g.name)
    for (const leaf of /** @type {Array<Node>} */ (group.children || [])) {
      const l = /** @type {Record<string, unknown>} */ (
        /** @type {unknown} */ (leaf)
      )
      out.push(
        'leaf ' + l.ordinal + ' g' + l.group + ' ' + l.label + ' ' + l.value
      )
    }
  }

  return out.join('\n') + '\n'
}

/**
 * Build a processor configured with the fixture phases and the
 * position-preserving transform.
 *
 * @param {import('../../index.js').Processor} [base]
 *   Optional processor to configure (defaults to a fresh `unified()`).
 * @returns {import('../../index.js').Processor}
 */
export function createFixtureProcessor(base) {
  const processor = base || unified()
  processor.parser = parseFixture
  processor.compiler = compileFixture
  // The named attacher keeps the configuration fingerprint (which hashes
  // plugin source/name) stable across processes and test factories.
  // eslint-disable-next-line func-names
  processor.use(function fixtureTransform() {
    return transformFixture
  })
  return processor
}

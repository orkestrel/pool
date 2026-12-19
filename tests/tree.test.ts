import type { TLACase } from '@orkestrel/test'
import {
	appendMatrixConflict,
	buildMatrixSubjects,
	collectMatrixOwed,
	dropMatrixRow,
	executeScenarios,
	renderMatrixFindings,
	renderTLAFindings,
	replaceMatrixOutcome,
	scanMatrix,
	scanMatrixCases,
	scanMatrixIdle,
	scanMatrixSilent,
	scanMatrixSpoken,
	scanMatrixTransitions,
	scanMatrixUnlisted,
} from '@orkestrel/test'
import { listTLASpecs, readTLASpec, scanTLA, scanTLACitations } from '@orkestrel/test/server'
import * as tla from 'tla'
import { describe, expect, it } from 'vitest'
import {
	appendRawPoolMatrixRow,
	buildPoolScenarios,
	collectPoolCases,
	createPoolScenarioContext,
	POOL_EVENTS_MATRIX,
	POOL_SPOKEN_RULES,
	POOL_STATES,
	readPoolMatrix,
	TLA_CASES,
	TLA_FIXTURES_DIRECTORY,
	WORKSPACE_ROOT,
} from './setupServer.js'

const POOL_MATRIX = readPoolMatrix()

describe('pool lifecycle transition matrix proofs', () => {
	it('passes structural validation and has zero conflicts across ruled and today', () => {
		const findings = scanMatrix(POOL_MATRIX)

		expect(POOL_MATRIX.findings).toEqual([])
		expect(POOL_MATRIX.rows).toHaveLength(26)
		expect(renderMatrixFindings(findings)).toBe('')
		expect(findings).toEqual([])
		expect(collectMatrixOwed([POOL_MATRIX])).toEqual([])
	})

	it('proves state-event completeness, determinism, reachability, terminal immutability, and zero sinks', () => {
		const ruled = scanMatrixTransitions(POOL_MATRIX, {
			states: [...POOL_STATES],
			events: [...POOL_EVENTS_MATRIX],
			initial: ['unstarted'],
			terminal: ['destroyed'],
			time: 'ruled',
		})
		const today = scanMatrixTransitions(POOL_MATRIX, {
			states: [...POOL_STATES],
			events: [...POOL_EVENTS_MATRIX],
			initial: ['unstarted'],
			terminal: ['destroyed'],
			time: 'today',
		})

		expect(renderMatrixFindings(ruled)).toBe('')
		expect(renderMatrixFindings(today)).toBe('')
		expect(ruled).toEqual([])
		expect(today).toEqual([])
	})

	it('covers every declared Pool state and event in condition columns', () => {
		const missingStates = scanMatrixUnlisted(POOL_MATRIX, 'from', [...POOL_STATES])
		const missingEvents = scanMatrixUnlisted(POOL_MATRIX, 'event', [...POOL_EVENTS_MATRIX])

		expect(renderMatrixFindings(missingStates)).toBe('')
		expect(renderMatrixFindings(missingEvents)).toBe('')
		expect(missingStates).toEqual([])
		expect(missingEvents).toEqual([])
	})

	it('grounds every rationale sentence in matching condition checks', () => {
		const findings = scanMatrixSpoken(POOL_MATRIX, POOL_SPOKEN_RULES)

		expect(renderMatrixFindings(findings)).toBe('')
		expect(findings).toEqual([])
	})

	it('reaches every rule row and verifies all 45 real Pool transitions without silent outcomes', async () => {
		const subjects = buildMatrixSubjects({ from: POOL_STATES, event: POOL_EVENTS_MATRIX })
		const cases = await collectPoolCases()

		expect(cases).toHaveLength(45)
		expect(renderMatrixFindings(scanMatrixIdle(POOL_MATRIX, subjects, 'today'))).toBe('')
		expect(renderMatrixFindings(scanMatrixSilent(POOL_MATRIX, subjects, 'to', 'today'))).toBe('')
		expect(renderMatrixFindings(scanMatrixSilent(POOL_MATRIX, subjects, 'outcome', 'today'))).toBe(
			'',
		)
		expect(renderMatrixFindings(scanMatrixCases(POOL_MATRIX, cases, 'today'))).toBe('')
		expect(renderMatrixFindings(scanMatrixCases(POOL_MATRIX, cases, 'ruled'))).toBe('')
	})

	it('drives all 45 StateScenario transitions sequentially through executeScenarios', async () => {
		const scenarios = buildPoolScenarios()

		await executeScenarios(scenarios, () => createPoolScenarioContext())

		expect(scenarios).toHaveLength(45)
	})
})

describe('pool matrix planted negative controls', () => {
	it('catches a dropped transition row through scanMatrixTransitions and scanMatrixCases', async () => {
		const mutated = dropMatrixRow(POOL_MATRIX, 'pool-1')
		const transitionFindings = scanMatrixTransitions(mutated, {
			states: [...POOL_STATES],
			events: [...POOL_EVENTS_MATRIX],
			initial: ['unstarted'],
			terminal: ['destroyed'],
			time: 'today',
		})
		const caseFindings = scanMatrixCases(mutated, await collectPoolCases(), 'today')

		expect(
			transitionFindings.some((finding) => finding.detail.includes('missing transition cell')),
		).toBe(true)
		expect(caseFindings.some((finding) => finding.rule === 'outcome')).toBe(true)
	})

	it('catches a planted outcome conflict through scanMatrix and scanMatrixTransitions', () => {
		const mutated = appendMatrixConflict(POOL_MATRIX, 'pool-1', 'to', 'spent', 'pool-999')
		const staticFindings = scanMatrix(mutated)
		const transitionFindings = scanMatrixTransitions(mutated, {
			states: [...POOL_STATES],
			events: [...POOL_EVENTS_MATRIX],
			initial: ['unstarted'],
			terminal: ['destroyed'],
			time: 'today',
		})

		expect(staticFindings.some((finding) => finding.rule === 'conflict')).toBe(true)
		expect(
			transitionFindings.some((finding) => finding.detail.includes('conflicting transitions')),
		).toBe(true)
	})

	it('catches an unreachable state through scanMatrixTransitions', () => {
		const mutated = appendRawPoolMatrixRow(
			'| pool-999 | orphan | start | orphan | resolved | Orphaned state loop. | holds | |',
		)
		const findings = scanMatrixTransitions(mutated, {
			states: [...POOL_STATES, 'orphan'],
			events: [...POOL_EVENTS_MATRIX],
			initial: ['unstarted'],
			terminal: ['destroyed'],
			time: 'today',
		})

		expect(
			findings.some((finding) => finding.detail.includes('state is unreachable from initial')),
		).toBe(true)
	})

	it('catches a terminal-state exit through scanMatrixTransitions', () => {
		const mutated = replaceMatrixOutcome(POOL_MATRIX, 'pool-25', 'to', 'idle')
		const findings = scanMatrixTransitions(mutated, {
			states: [...POOL_STATES],
			events: [...POOL_EVENTS_MATRIX],
			initial: ['unstarted'],
			terminal: ['destroyed'],
			time: 'today',
		})

		expect(
			findings.some((finding) => finding.detail.includes('terminal state transitions to idle')),
		).toBe(true)
	})

	it('catches a non-terminal sink state through scanMatrixTransitions', () => {
		const withSink = appendRawPoolMatrixRow(
			`| pool-24 | unstarted | destroy | sink | resolved | Enters sink state. | holds | |\n| pool-27 | idle | destroy | destroyed | resolved | Enters destroyed from idle. | holds | |\n| pool-28 | leased | destroy | destroyed | resolved | Enters destroyed from leased. | holds | |\n| pool-29 | spent | destroy | destroyed | resolved | Enters destroyed from spent. | holds | |\n| pool-30 | destroyed | destroy | destroyed | resolved | Remains destroyed. | holds | |\n| pool-31 | sink | ${POOL_EVENTS_MATRIX.join(' \\| ')} | sink | noOp | Loops inside sink state. | holds | |`,
			['pool-24'],
		)
		const findings = scanMatrixTransitions(withSink, {
			states: [...POOL_STATES, 'sink'],
			events: [...POOL_EVENTS_MATRIX],
			initial: ['unstarted'],
			terminal: ['destroyed'],
			time: 'today',
		})

		expect(
			findings.some(
				(finding) =>
					finding.id === 'sink' &&
					finding.detail.includes('reachable non-terminal state has no outgoing exit'),
			),
		).toBe(true)
	})

	it('catches an unlisted catalog value through scanMatrixUnlisted', () => {
		const findings = scanMatrixUnlisted(POOL_MATRIX, 'event', [...POOL_EVENTS_MATRIX, 'resize'])

		expect(findings).toEqual([
			{ id: 'resize', rule: 'column', detail: 'no row names it as a event' },
		])
	})

	it('catches an ungrounded prose rationale through scanMatrixSpoken', () => {
		const mutated = appendRawPoolMatrixRow(
			'| pool-999 | | destroy | destroyed | resolved | While leased, destroy tears down the pool. | holds | |',
		)
		const findings = scanMatrixSpoken(mutated, POOL_SPOKEN_RULES)

		expect(
			findings.some((finding) => finding.id === 'pool-999' && finding.rule === 'condition'),
		).toBe(true)
	})
})

describe('TLA-ts concurrency models', () => {
	it('lists every tracked TLA-ts specification 1:1 with TLA_CASES', () => {
		const names = TLA_CASES.map((entry: TLACase) => entry.name)
		expect(listTLASpecs(TLA_FIXTURES_DIRECTORY)).toStrictEqual(
			names.toSorted((left, right) => left.localeCompare(right, 'en')),
		)
	})

	it.for(TLA_CASES)(
		'verifies $name TLA-ts model and negative controls',
		{ timeout: 60_000 },
		async (entry) => {
			const source = readTLASpec(TLA_FIXTURES_DIRECTORY, entry.name)
			expect(renderTLAFindings(scanTLACitations(WORKSPACE_ROOT, entry, source))).toBe('')
			const result = await scanTLA(tla, entry, source)
			expect(renderTLAFindings(result.findings)).toBe('')
			expect(result.distinct).toBeGreaterThan(0)
		},
	)
})

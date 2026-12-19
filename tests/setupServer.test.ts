import { describe, expect, it } from 'vitest'
import {
	appendRawPoolMatrixRow,
	buildPoolScenarios,
	buildPoolTransitions,
	collectPoolCases,
	createPoolScenarioContext,
	POOL_EVENTS_MATRIX,
	POOL_OUTCOMES,
	POOL_SPOKEN_RULES,
	POOL_STATES,
	readPoolMatrix,
	TLA_CASES,
	TLA_FIXTURES_DIRECTORY,
	WORKSPACE_ROOT,
} from './setupServer.js'

describe('pool matrix catalogs and loaders', () => {
	it('reads the pool matrix fixture with zero parse findings', () => {
		const matrix = readPoolMatrix()

		expect(matrix.scope).toBe('pool')
		expect(matrix.findings).toEqual([])
		expect(matrix.rows).toHaveLength(26)
	})

	it('exports frozen state, event, outcome, and spoken catalogs', () => {
		expect(Object.isFrozen(POOL_STATES)).toBe(true)
		expect(Object.isFrozen(POOL_EVENTS_MATRIX)).toBe(true)
		expect(Object.isFrozen(POOL_OUTCOMES)).toBe(true)
		expect(Object.isFrozen(POOL_SPOKEN_RULES)).toBe(true)
		expect(POOL_STATES).toEqual(['unstarted', 'idle', 'leased', 'spent', 'destroyed'])
		expect(POOL_EVENTS_MATRIX).toHaveLength(9)
		expect(POOL_OUTCOMES).toHaveLength(7)
		expect(POOL_SPOKEN_RULES).toHaveLength(2)
	})

	it('builds all 45 transitions, scenarios, and real-pool cases', async () => {
		const transitions = buildPoolTransitions()
		const scenarios = buildPoolScenarios()
		const cases = await collectPoolCases()

		expect(transitions).toHaveLength(45)
		expect(scenarios).toHaveLength(45)
		expect(cases).toHaveLength(45)
	})
})

describe('PoolScenarioContext and matrix mutation helpers', () => {
	it('arranges idle state, acquires a valid resource, and verifies leased state', async () => {
		const matrix = readPoolMatrix()
		const context = createPoolScenarioContext(1)

		await context.arrange('idle')
		await context.act('acquireValid')
		await context.assert('leased', matrix)

		expect(context.outcome).toBe('leased')
		expect(context.pool.size).toBe(0)
	})

	it('appends raw pool matrix rows and drops named ids', () => {
		const matrix = readPoolMatrix()
		const appended = appendRawPoolMatrixRow(
			'| pool-998 | orphan | start | orphan | resolved | Orphaned state row. | holds | |',
			['pool-1'],
		)
		expect(appended.rows).toHaveLength(matrix.rows.length)
	})

	it('exports frozen TLA_CASES and the fixture directory URL', () => {
		expect(WORKSPACE_ROOT.protocol).toBe('file:')
		expect(TLA_FIXTURES_DIRECTORY.protocol).toBe('file:')
		expect(Object.isFrozen(TLA_CASES)).toBe(true)
		expect(TLA_CASES.map((entry) => entry.name)).toEqual([
			'fifoValidationTeardown',
			'floorOwedRestart',
		])
	})
})

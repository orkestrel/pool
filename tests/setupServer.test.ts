import { describe, expect, it } from 'vitest'
import {
	appendMatrixConflict,
	appendRawPoolMatrixRow,
	buildMatrixSubjects,
	buildPoolScenarios,
	buildPoolTransitions,
	collectPoolCases,
	createPoolScenarioContext,
	dropMatrixRow,
	POOL_EVENTS_MATRIX,
	POOL_OUTCOMES,
	POOL_SPOKEN_RULES,
	POOL_STATES,
	readPoolMatrix,
	replaceMatrixOutcome,
	replaceMatrixWhy,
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

	it('builds all 45 transitions, scenarios, subjects, and real-pool cases', async () => {
		const subjects = buildMatrixSubjects({ from: POOL_STATES, event: POOL_EVENTS_MATRIX })
		const transitions = buildPoolTransitions()
		const scenarios = buildPoolScenarios()
		const cases = await collectPoolCases()

		expect(subjects).toHaveLength(45)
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

	it('drops a row, replaces outcomes and rationale, and appends conflicts or raw rows', () => {
		const matrix = readPoolMatrix()

		const dropped = dropMatrixRow(matrix, 'pool-1')
		expect(dropped.rows).toHaveLength(matrix.rows.length - 1)
		expect(dropped.rows.some((row) => row.id === 'pool-1')).toBe(false)

		const retargeted = replaceMatrixOutcome(matrix, 'pool-24', 'to', 'idle')
		const replacedRow = retargeted.rows.find((row) => row.id === 'pool-24')
		expect(replacedRow?.outcomes.find((outcome) => outcome.key === 'to')?.value).toBe('idle')

		const reworded = replaceMatrixWhy(matrix, 'pool-1', 'Updated rationale.')
		expect(reworded.rows.find((row) => row.id === 'pool-1')?.why).toBe('Updated rationale.')

		const conflicted = appendMatrixConflict(matrix, 'pool-1', 'pool-999', 'to', 'spent')
		expect(conflicted.rows).toHaveLength(matrix.rows.length + 1)

		const appended = appendRawPoolMatrixRow(
			'| pool-998 | orphan | start | orphan | resolved | Orphaned state row. | holds | |',
			['pool-1'],
		)
		expect(appended.rows).toHaveLength(matrix.rows.length)
	})
})

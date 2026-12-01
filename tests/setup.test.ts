import { describe, expect, it } from 'vitest'
import { Pool, PoolError, isPoolError } from '@src/core'
import {
	HookCondition,
	HookSequence,
	POOL_EVENTS,
	ReentrantClient,
	SpecializedPoolError,
	createFloorFixture,
} from './setup.js'

describe('createFloorFixture', () => {
	it('records real hook calls, resource identity, and disposal signals', async () => {
		const fixture = createFloorFixture()
		await fixture.pool.start()
		const token = await fixture.pool.acquire()
		expect(fixture.resources).toEqual([token.value])
		expect(fixture.signals.get(token.value)?.aborted).toBe(false)
		await fixture.pool.destroy()
		expect(fixture.destroyed).toEqual([token.value])
		expect(fixture.signals.get(token.value)?.aborted).toBe(true)
		expect(fixture.attempts).toBe(1)
	})
})

describe('POOL_EVENTS', () => {
	it('is frozen so a consumer cannot mutate the shared table', () => {
		expect(Object.isFrozen(POOL_EVENTS)).toBe(true)
	})

	it('carries no duplicate event name', () => {
		expect(new Set(POOL_EVENTS).size).toBe(POOL_EVENTS.length)
	})

	it('covers exactly the lifecycle events a Pool emitter recorder must bind, derived independently from the emitted payload shape', () => {
		// Second route: a literal keyed by the same lifecycle events `PoolEventMap` names,
		// each carrying its emitted (empty) payload tuple, so the membership check does not
		// read `POOL_EVENTS` itself back through the type it is meant to prove.
		const emittedPayloads: Readonly<Record<(typeof POOL_EVENTS)[number], readonly []>> =
			Object.freeze({
				create: [],
				acquire: [],
				release: [],
				destroy: [],
			})

		expect([...POOL_EVENTS].sort()).toEqual(Object.keys(emittedPayloads).sort())
	})
})

describe('SpecializedPoolError', () => {
	it('extends PoolError and preserves its branded code and cause', () => {
		const cause = new Error('boom')
		const error = new SpecializedPoolError({ code: 'invalid', cause })

		expect(error).toBeInstanceOf(PoolError)
		expect(error).toBeInstanceOf(SpecializedPoolError)
		expect(isPoolError(error)).toBe(true)
		expect(error.code).toBe('invalid')
		expect(error.cause).toBe(cause)
	})
})

describe('HookSequence', () => {
	it('returns consecutive zero-based values on next and incremented values on advance', () => {
		const sequence = new HookSequence()

		expect(sequence.count).toBe(0)
		expect(sequence.next()).toBe(0)
		expect(sequence.next()).toBe(1)
		expect(sequence.advance()).toBe(3)
		expect(sequence.count).toBe(3)
	})
})

describe('HookCondition', () => {
	it('reads the initial boolean value and updates it through set', () => {
		const condition = new HookCondition(false)

		expect(condition.value).toBe(false)
		condition.set(true)
		expect(condition.value).toBe(true)
	})
})

describe('ReentrantClient', () => {
	it('acquires and consumes a pooled value once and refuses duplicate acquisition or missing pending work', async () => {
		const unstarted = new ReentrantClient()
		expect(() => unstarted.consume(() => {})).toThrow(
			'destroy listener did not reenter acquisition',
		)

		const pool = new Pool<number>({
			create: () => 42,
			destroy: () => {},
		})
		await pool.start()

		const client = new ReentrantClient()
		const observed: number[] = []
		client.acquire(pool)
		expect(client.pending).toBeInstanceOf(Promise)
		expect(() => client.acquire(pool)).toThrow('reentrant acquisition already started')

		const completion = client.consume((value) => {
			observed.push(value)
		})
		expect(client.completion).toBe(completion)
		expect(() => client.consume(() => {})).toThrow('reentrant consumption already started')

		await completion
		expect(observed).toEqual([42])
		await pool.destroy()
	})
})

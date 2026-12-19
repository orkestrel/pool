import type { Matrix, MatrixCase, StateScenario, StateTransition, TLACase } from '@orkestrel/test'
import type { PoolInterface, PoolToken } from '@src/core'
import type { FloorFixture, FloorResource } from './setup.js'
import { readFileSync } from 'node:fs'
import {
	buildMatrixTransitions,
	filterMatrixDistinct,
	parseMatrix,
	resolveMatrix,
	resolveRoot,
	waitForCondition,
	waitForDelay,
} from '@orkestrel/test'
import { readMatrix } from '@orkestrel/test/server'
import { createPool, isPoolError, Pool } from '@src/core'
import { HookCondition } from './setup.js'

/** Resolves the workspace root URL anchored from `tests/setupServer.ts`. */
export const WORKSPACE_ROOT: URL = resolveRoot(import.meta)
const MATRIX_DIRECTORY = new URL('tests/fixtures/matrices/', WORKSPACE_ROOT)
const MATRIX_FILE = new URL('tests/fixtures/matrices/pool.md', WORKSPACE_ROOT)

/** Lists all lifecycle states modeled for `Pool`. */
export const POOL_STATES: readonly PoolLifecycleState[] = Object.freeze([
	'unstarted',
	'idle',
	'leased',
	'spent',
	'destroyed',
])

/** Lists all lifecycle events modeled for `Pool`. */
export const POOL_EVENTS_MATRIX: readonly PoolLifecycleEvent[] = Object.freeze([
	'start',
	'acquireValid',
	'acquireInvalid',
	'acquireAborted',
	'release',
	'clear',
	'tokenDestroy',
	'watchLoss',
	'destroy',
])

/** Lists all operation outcomes modeled for `Pool`. */
export const POOL_OUTCOMES: readonly string[] = Object.freeze([
	'resolved',
	'leased',
	'queued',
	'rejectedCreate',
	'rejectedDestroyed',
	'rejectedAbort',
	'noOp',
])

/** Maps prose concepts in `pool.md` to the condition columns that must ground them. */
export const POOL_SPOKEN_RULES: ReadonlyArray<
	readonly [pattern: RegExp, fields: readonly string[]]
> = Object.freeze([
	[
		/\bwhile unstarted\b|\bwhile idle\b|\bwhile leased\b|\bwhile spent\b|\bonce destroyed\b/iu,
		['from'],
	],
	[
		/\bacquire\b|\bvalidation\b|\baborted\b|\brelease\b|\bclear\b|\bdisposal\b|\bwatch loss\b/iu,
		['event'],
	],
])

/** Names a modeled `Pool` lifecycle state. */
export type PoolLifecycleState = 'unstarted' | 'idle' | 'leased' | 'spent' | 'destroyed'

/** Names a modeled `Pool` lifecycle event. */
export type PoolLifecycleEvent =
	| 'start'
	| 'acquireValid'
	| 'acquireInvalid'
	| 'acquireAborted'
	| 'release'
	| 'clear'
	| 'tokenDestroy'
	| 'watchLoss'
	| 'destroy'

/** Names a modeled `Pool` operation outcome. */
export type PoolLifecycleOutcome =
	| 'resolved'
	| 'leased'
	| 'queued'
	| 'rejectedCreate'
	| 'rejectedDestroyed'
	| 'rejectedAbort'
	| 'noOp'

interface PoolSeededFixture {
	readonly pool: PoolInterface<FloorResource>
	readonly resources: FloorResource[]
	readonly destroyed: FloorResource[]
	readonly valid: HookCondition
	readonly readAttempts: () => number
}

function buildPoolMatrixOptions(
	valid: HookCondition,
	resources: FloorResource[],
	destroyed: FloorResource[],
	attempts: { count: number },
): {
	readonly min: number
	readonly max: number
	readonly restarts: number
	readonly capacity: number
	readonly create: () => FloorResource
	readonly destroy: (resource: FloorResource) => void
	readonly validate: () => boolean
	readonly watch: (resource: FloorResource) => Promise<void>
} {
	return {
		min: 1,
		max: 1,
		restarts: 0,
		capacity: 1,
		create: () => {
			attempts.count += 1
			const resource: FloorResource = { loss: Promise.withResolvers<void>() }
			resources.push(resource)
			return resource
		},
		destroy: (resource: FloorResource) => {
			destroyed.push(resource)
		},
		validate: () => valid.value,
		watch: (resource: FloorResource) => resource.loss.promise,
	}
}

function createPoolMatrixFixture(useFactory: boolean): PoolSeededFixture {
	const valid = new HookCondition(true)
	const resources: FloorResource[] = []
	const destroyed: FloorResource[] = []
	const attempts = { count: 0 }
	const options = buildPoolMatrixOptions(valid, resources, destroyed, attempts)
	const pool = useFactory ? createPool(options) : new Pool(options)
	return {
		pool,
		resources,
		destroyed,
		valid,
		readAttempts: () => attempts.count,
	}
}

async function measurePendingOutcome(pending: Promise<PoolToken<FloorResource>>): Promise<{
	readonly outcome: PoolLifecycleOutcome
	readonly token?: PoolToken<FloorResource>
}> {
	const tagged = pending.then(
		(token) => ({ kind: 'leased' as const, token }),
		(error: unknown) => ({ kind: 'rejected' as const, error }),
	)
	const race = await Promise.race([
		tagged,
		waitForDelay(5).then(() => ({ kind: 'queued' as const })),
	])
	if (race.kind === 'queued') {
		void pending.catch(() => {})
		return { outcome: 'queued' }
	}
	if (race.kind === 'leased') {
		return { outcome: 'leased', token: race.token }
	}
	if (isPoolError(race.error)) {
		if (race.error.code === 'destroyed') return { outcome: 'rejectedDestroyed' }
		if (race.error.code === 'create') return { outcome: 'rejectedCreate' }
	}
	return { outcome: 'rejectedAbort' }
}

async function measureVoidOutcome(promise: Promise<void>): Promise<PoolLifecycleOutcome> {
	try {
		await promise
		return 'resolved'
	} catch (error: unknown) {
		if (isPoolError(error) && error.code === 'destroyed') return 'rejectedDestroyed'
		if (isPoolError(error) && error.code === 'create') return 'rejectedCreate'
		return 'rejectedAbort'
	}
}

function readObservedState(
	pool: PoolInterface<FloorResource>,
	started: boolean,
): PoolLifecycleState {
	if (pool.active === 1 && pool.size === 1 && pool.idle === 0) return 'leased'
	if (pool.idle === 1 && pool.size === 1 && pool.active === 0) return 'idle'
	return started ? 'spent' : 'unstarted'
}

/** Holds the live `Pool` instance and observed outcome for one statechart scenario run. */
export class PoolScenarioContext {
	readonly #fixture: PoolSeededFixture
	#from: PoolLifecycleState = 'unstarted'
	#event: PoolLifecycleEvent = 'start'
	#outcome: PoolLifecycleOutcome = 'resolved'
	#started = false
	#destroyed = false
	#activeToken: PoolToken<FloorResource> | undefined
	#priorToken: PoolToken<FloorResource> | undefined

	constructor(useFactory = false) {
		this.#fixture = createPoolMatrixFixture(useFactory)
	}

	/** Reads the recorded operation outcome from the last `act` step. */
	get outcome(): PoolLifecycleOutcome {
		return this.#outcome
	}

	/** Reads the underlying `PoolInterface` under test. */
	get pool(): PoolInterface<FloorResource> {
		return this.#fixture.pool
	}

	/** Arranges the `Pool` into the requested `from` lifecycle state. */
	async arrange(from: PoolLifecycleState): Promise<void> {
		this.#from = from
		if (from === 'unstarted') return
		await this.#fixture.pool.start()
		this.#started = true
		if (from === 'idle') {
			const token = await this.#fixture.pool.acquire()
			token.release()
			this.#priorToken = token
			return
		}
		if (from === 'leased') {
			this.#activeToken = await this.#fixture.pool.acquire()
			return
		}
		if (from === 'spent') {
			const token = await this.#fixture.pool.acquire()
			token.release()
			this.#priorToken = token
			const latest = this.#fixture.resources.at(-1)
			if (latest === undefined) throw new Error('Expected seeded floor resource for spent arrange')
			latest.loss.resolve()
			await waitForCondition(
				'pool enters spent state after watch loss on idle record',
				() => this.#fixture.pool.size === 0,
			)
			return
		}
		await this.#fixture.pool.destroy()
		this.#destroyed = true
	}

	/** Executes one lifecycle event against the arranged `Pool`. */
	async act(event: PoolLifecycleEvent): Promise<void> {
		this.#event = event
		if (event === 'start') {
			this.#outcome = await measureVoidOutcome(this.#fixture.pool.start())
			if (this.#outcome === 'resolved') this.#started = true
			return
		}
		if (event === 'acquireValid' || event === 'acquireInvalid') {
			this.#fixture.valid.set(event === 'acquireValid')
			const result = await measurePendingOutcome(this.#fixture.pool.acquire())
			this.#outcome = result.outcome
			if (result.token !== undefined) this.#activeToken = result.token
			return
		}
		if (event === 'acquireAborted') {
			const abortReason = new Error('caller aborted')
			const settled = await measurePendingOutcome(
				this.#fixture.pool.acquire(AbortSignal.abort(abortReason)),
			)
			this.#outcome = settled.outcome
			return
		}
		if (event === 'release') {
			if (this.#activeToken !== undefined) {
				this.#activeToken.release()
				this.#priorToken = this.#activeToken
				this.#activeToken = undefined
				this.#outcome = this.#destroyed ? 'noOp' : 'resolved'
				return
			}
			this.#priorToken?.release()
			this.#outcome = 'noOp'
			return
		}
		if (event === 'clear') {
			this.#outcome = await measureVoidOutcome(this.#fixture.pool.clear())
			return
		}
		if (event === 'tokenDestroy') {
			if (this.#activeToken !== undefined) {
				const token = this.#activeToken
				this.#activeToken = undefined
				this.#priorToken = token
				await token.destroy()
				if (!this.#destroyed) {
					await waitForCondition(
						'pool refills warm floor after leased token destroy',
						() => this.#fixture.pool.idle === 1,
					)
					this.#outcome = 'resolved'
				} else {
					this.#outcome = 'noOp'
				}
				return
			}
			await this.#priorToken?.destroy()
			this.#outcome = 'noOp'
			return
		}
		if (event === 'watchLoss') {
			if (this.#from === 'unstarted' || this.#from === 'spent' || this.#from === 'destroyed') {
				this.#outcome = 'noOp'
				return
			}
			const latest = this.#fixture.resources.at(-1)
			if (latest === undefined) throw new Error('Expected live resource for watchLoss')
			const priorDestroyed = this.#fixture.destroyed.length
			latest.loss.resolve()
			if (this.#from === 'idle') {
				await waitForCondition(
					'pool exhausts floor after idle watchLoss',
					() => this.#fixture.pool.size === 0 && this.#fixture.destroyed.length > priorDestroyed,
				)
			} else {
				await waitForCondition(
					'pool refills floor after leased watchLoss',
					() => this.#fixture.pool.idle === 1 && this.#fixture.destroyed.length > priorDestroyed,
				)
				this.#priorToken = this.#activeToken
				this.#activeToken = undefined
			}
			this.#outcome = 'resolved'
			return
		}
		this.#outcome = await measureVoidOutcome(this.#fixture.pool.destroy())
		this.#destroyed = true
	}

	/** Asserts that the pool reached `to` and matched the matrix outcome, then cleans up. */
	async assert(to: PoolLifecycleState, matrix: Matrix): Promise<void> {
		try {
			const expected = resolveMatrix(matrix, { from: this.#from, event: this.#event }, 'today')
			if (expected.to !== to || expected.outcome !== this.#outcome) {
				throw new Error(
					`Matrix mismatch for (${this.#from}, ${this.#event}): expected ${JSON.stringify(expected)}, got to=${to}, outcome=${this.#outcome}`,
				)
			}
			if (to === 'destroyed') {
				if (
					this.#fixture.pool.size !== 0 ||
					this.#fixture.pool.idle !== 0 ||
					this.#fixture.pool.active !== 0
				) {
					throw new Error('Destroyed pool must hold zero resources')
				}
				const postStart = await measureVoidOutcome(this.#fixture.pool.start())
				if (postStart !== 'rejectedDestroyed') {
					throw new Error(`Destroyed pool start returned ${postStart}`)
				}
				return
			}
			const observed = readObservedState(this.#fixture.pool, this.#started)
			if (observed !== to) {
				throw new Error(
					`State mismatch for (${this.#from}, ${this.#event}): expected ${to}, observed ${observed} (size=${this.#fixture.pool.size}, idle=${this.#fixture.pool.idle}, active=${this.#fixture.pool.active}, attempts=${this.#fixture.readAttempts()})`,
				)
			}
			if (to === 'unstarted' && this.#fixture.readAttempts() !== 0) {
				throw new Error('Unstarted pool must not attempt resource creation')
			}
			if (to === 'spent') {
				const probe = await measurePendingOutcome(this.#fixture.pool.acquire())
				if (probe.outcome !== 'rejectedCreate') {
					throw new Error(`Spent pool acquire probe returned ${probe.outcome}`)
				}
			}
		} finally {
			this.#activeToken?.release()
			await this.#fixture.pool.destroy()
		}
	}
}

/** Reads and parses the tracked `pool` Markdown decision matrix fixture. */
export function readPoolMatrix(): Matrix {
	return readMatrix(MATRIX_DIRECTORY, 'pool')
}

/** Builds typed `StateTransition` records for all 45 `(from × event)` cells. */
export function buildPoolTransitions(): ReadonlyArray<
	StateTransition<PoolLifecycleState, PoolLifecycleEvent>
> {
	return buildMatrixTransitions(readPoolMatrix(), POOL_STATES, POOL_EVENTS_MATRIX, 'today')
}

/** Builds executable `StateScenario` records covering all 45 `Pool` transitions. */
export function buildPoolScenarios(): ReadonlyArray<
	StateScenario<PoolLifecycleState, PoolLifecycleEvent, PoolScenarioContext>
> {
	const matrix = readPoolMatrix()
	return buildPoolTransitions().map((transition) => ({
		transition,
		async arrange(context, state) {
			await context.arrange(state)
		},
		async act(context, event) {
			await context.act(event)
		},
		async assert(context, state) {
			await context.assert(state, matrix)
		},
	}))
}

/** Creates a fresh `PoolScenarioContext` alternating between `new Pool(...)` and `createPool(...)`. */
export function createPoolScenarioContext(index = 0): PoolScenarioContext {
	return new PoolScenarioContext(index % 2 === 1)
}

/** Executes all 45 `(from × event)` transitions against real `Pool` instances and returns distinct `MatrixCase` rows. */
export async function collectPoolCases(): Promise<readonly MatrixCase[]> {
	const matrix = readPoolMatrix()
	const transitions = buildPoolTransitions()
	const cases: MatrixCase[] = []
	for (const [index, transition] of transitions.entries()) {
		const context = createPoolScenarioContext(index)
		await context.arrange(transition.from)
		await context.act(transition.event)
		await context.assert(transition.to, matrix)
		cases.push({
			label: transition.name,
			subject: { from: transition.from, event: transition.event },
			observed: { to: transition.to, outcome: context.outcome },
		})
	}
	return filterMatrixDistinct(cases)
}

/** Appends a raw Markdown rule line to the `pool` matrix text (optionally dropping row ids) and re-parses it. */
export function appendRawPoolMatrixRow(rawLine: string, dropIds: readonly string[] = []): Matrix {
	const lines = readFileSync(MATRIX_FILE, 'utf8')
		.trimEnd()
		.split(/\r?\n/u)
		.filter((line) => !dropIds.some((id) => line.startsWith(`| ${id} `)))
	return parseMatrix('pool', `${lines.join('\n')}\n${rawLine}\n`)
}

/** Resolves the directory containing tracked TLA-ts specifications. */
export const TLA_FIXTURES_DIRECTORY: URL = new URL('tests/fixtures/tla/', WORKSPACE_ROOT)

/** Lists the bounded TLA-ts specifications and planted negative controls for `Pool`. */
export const TLA_CASES: readonly TLACase[] = Object.freeze([
	Object.freeze({
		name: 'fifoValidationTeardown',
		subjects: Object.freeze(['src/core/Pool.ts']),
		deadlock: false,
		invariants: Object.freeze([
			'fifoOrderPreserved',
			'noGrantOfLostOrDestroyedRecord',
			'teardownBarrierOrder',
			'noDoubleDispose',
		]),
		states: 512,
		controls: Object.freeze([
			Object.freeze({
				target: 'fifoOrderPreserved',
				from: "export function commitW1(): void {\n\tif (state.ending || state.w1 !== 'ready') return\n\tif (state.w0 === 'queued' || state.w0 === 'validating' || state.w0 === 'ready') return",
				to: "export function commitW1(): void {\n\tif (state.ending || state.w1 !== 'ready') return",
			}),
			Object.freeze({
				target: 'noGrantOfLostOrDestroyedRecord',
				from: "export function commitW0(): void {\n\tif (state.ending || state.w0 !== 'ready') return\n\tif (state.r0 !== 'ready') {\n\t\tstate.w0 = 'queued'\n\t\treturn\n\t}\n\tstate.w0 = 'leased'\n\tstate.r0 = 'leased'",
				to: "export function commitW0(): void {\n\tif (state.ending || state.w0 !== 'ready') return\n\tstate.w0 = 'leased'\n\tif (state.r0 === 'ready') state.r0 = 'leased'",
			}),
			Object.freeze({
				target: 'teardownBarrierOrder',
				from: "if (state.r0 !== 'gone' || state.r1 !== 'gone') return",
				to: "if (state.r0 !== 'gone') return",
			}),
			Object.freeze({
				target: 'noDoubleDispose',
				from: "if (state.r0 === 'destroying' || state.r0 === 'gone') return",
				to: "if (state.r0 === 'gone') return",
			}),
		]),
	}),
	Object.freeze({
		name: 'floorOwedRestart',
		subjects: Object.freeze(['src/core/Pool.ts']),
		deadlock: false,
		invariants: Object.freeze([
			'resourcesWithinFloor',
			'noUnowedRefillWhenSpent',
			'noReplacementBesideSurvivor',
			'noRefillAfterTeardown',
		]),
		states: 512,
		controls: Object.freeze([
			Object.freeze({
				target: 'resourcesWithinFloor',
				from: '\tif (state.resources >= 1) return',
				to: '\tif (state.resources >= 2) return',
			}),
			Object.freeze({
				target: 'noUnowedRefillWhenSpent',
				from: '\tif (state.strikes > 0 && state.owed === 0) return',
				to: '\tif (state.strikes > 2 && state.owed === 0) return',
			}),
			Object.freeze({
				target: 'noReplacementBesideSurvivor',
				from: "if (outcome === 'fail') {\n\t\tstate.recordState = 'survivor'\n\t\tstate.owing = false\n\t\treturn\n\t}",
				to: "if (outcome === 'fail') {\n\t\tstate.recordState = 'survivor'\n\t\tstate.resources = state.resources - 1\n\t\tstate.owing = false\n\t\treturn\n\t}",
			}),
			Object.freeze({
				target: 'noRefillAfterTeardown',
				from: "if (state.lifecycle !== 'open' || !state.started || state.refilling) return",
				to: 'if (!state.started || state.refilling) return',
			}),
		]),
	}),
])

export type { FloorFixture }

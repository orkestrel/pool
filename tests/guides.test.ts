// The consumer-side guides-parity entry runs `@orkestrel/guide` against this
// repository's own `guides/README.md` manifest. The constants that follow are this
// package's own, as is the executed section that closes the file.

import { GuideCommand } from '@orkestrel/guide/server'
import { readInventory } from '@orkestrel/test/server'
import { createVitest } from 'vitest/node'

/** Every fence language this package's guides are allowed to use. */
const FENCE_LANGUAGES = Object.freeze(['text', 'ts'])
/** The fence language whose blocks count as worked examples. */
const EXAMPLE_LANGUAGE = 'ts'
/** The one guide this package sources, whose tagline the README pitch equals. */
const GUIDE_SPEC = 'guides/pool.md'
/** The package identity that binds its manifest, module map, and README pitch. */
const PACKAGE_NAME = '@orkestrel/pool'
/** Each import specifier this package's own guides may resolve against. */
const MODULES = Object.freeze({ [PACKAGE_NAME]: 'src/core', '@src/core': 'src/core' })
/**
 * Declarations deliberately kept out of the barrel, as `computeSymbolKey` strings.
 *
 * A class that one-class-per-file evicted from its single consumer cannot become a
 * local, so it stays exported without being public. Naming it here is what makes that
 * intentional rather than forgotten, and the assertion that follows it fails when a name
 * here stops being stranded, so the list cannot rot.
 */
const INTERNAL: readonly string[] = Object.freeze([])

await new GuideCommand({
	root: new URL('../', import.meta.url),
	patterns: ['src/**/*.ts', 'tests/**/*.ts', 'guides/*.md', '*.md', 'package.json'],
	modules: MODULES,
	languages: FENCE_LANGUAGES,
	language: EXAMPLE_LANGUAGE,
	reader: readInventory,
	runner: createVitest,
}).execute(async ({ files, report, rows }) => {
	const { computeSymbolKey, findMissingSymbols } = await import('@orkestrel/guide')
	const { requireValue } = await import('@orkestrel/test')
	const { createPool, PoolError, isPoolError, isPoolLimit, isPoolSignal } =
		await import('@src/core')
	const { describe, expect, it } = await import('vitest')
	const { getEventListeners } = await import('node:events')
	const own = requireValue(
		rows.find((row) => row.entry.spec === GUIDE_SPEC),
		`Missing manifest row: ${GUIDE_SPEC}`,
	)
	const manifest: unknown = JSON.parse(
		requireValue(files['package.json'], 'Missing inventory: package.json'),
	)
	if (
		typeof manifest !== 'object' ||
		manifest === null ||
		Array.isArray(manifest) ||
		!('name' in manifest)
	)
		throw new Error('Invalid package manifest: package.json')

	it('lists at least one guide in the manifest', () => {
		expect(report.input).toEqual([])
		expect(rows.length).toBeGreaterThan(0)
		expect(rows.map((row) => row.entry.spec)).toContain(GUIDE_SPEC)
		expect(own.entry.source).toBe('src/core')
	})

	// The example half of the equality case is silent over an empty population: with no
	// title on either side, the comparison has no pair. This pins the population this
	// repository's own guide contributes.
	it('pairs at least one example title across the guide and the source', () => {
		expect(report.examples.titles.filter((finding) => finding.spec === GUIDE_SPEC)).toEqual([])
	})

	it('opens the README with the guide tagline', () => {
		expect(manifest.name).toBe(PACKAGE_NAME)
		expect(report.pitch).toEqual([])
	})

	describe.for(rows.map((row) => ({ ...row, concept: row.entry.concept })))(
		'guide $concept',
		({ entry, guide, source }) => {
			it('uses only listed fence languages', () => {
				expect(report.fences.filter((finding) => finding.spec === entry.spec)).toEqual([])
			})

			it('extracts a non-empty documented surface', () => {
				expect(guide.surface().length).toBeGreaterThan(0)
			})

			it('carries a summary for every documented and declared symbol', () => {
				expect(guide.surface().filter((symbol) => symbol.summary === undefined)).toEqual([])
				expect(source.surface().filter((symbol) => symbol.summary === undefined)).toEqual([])
			})

			it('re-exports every direct declaration that is not named internal', () => {
				const stranded = findMissingSymbols(source.exports(), source.surface())
				expect(stranded.filter((key) => !INTERNAL.includes(key))).toEqual([])
			})

			it('names no symbol internal that the barrel already exports', () => {
				const stranded = findMissingSymbols(source.exports(), source.surface())
				expect(INTERNAL.filter((key) => !stranded.includes(key))).toEqual([])
			})

			it('re-exports only direct declarations', () => {
				expect(findMissingSymbols(source.surface(), source.exports())).toEqual([])
			})

			it('documents every barrel export', () => {
				expect(findMissingSymbols(source.surface(), guide.surface())).toEqual([])
			})

			it('documents only barrel exports', () => {
				expect(findMissingSymbols(guide.surface(), source.surface())).toEqual([])
			})

			it('exposes no hidden module-scope declarations', () => {
				expect(source.hidden().map(computeSymbolKey)).toEqual([])
			})

			it('documents a populated method group', () => {
				expect(report.sections.filter((finding) => finding.spec === entry.spec)).toEqual([])
			})

			it('keeps behavioral interfaces and implementing classes in parity', () => {
				expect(report.methods.filter((finding) => finding.spec === entry.spec)).toEqual([])
				expect(report.declarations.filter((finding) => finding.spec === entry.spec)).toEqual([])
			})

			it('keeps every compared summary and example equal to its source', () => {
				expect(report.drift.filter((finding) => finding.spec === entry.spec)).toEqual([])
			})

			it('documents an example for every Surface function', () => {
				expect(report.examples.fences.filter((finding) => finding.spec === entry.spec)).toEqual([])
				expect(report.examples.functions.filter((finding) => finding.spec === entry.spec)).toEqual(
					[],
				)
			})

			it('documents an example for every method', () => {
				expect(report.examples.methods.filter((finding) => finding.spec === entry.spec)).toEqual([])
			})

			it('imports only real exports in every ```ts fence', () => {
				expect(report.imports.filter((finding) => finding.spec === entry.spec)).toEqual([])
			})

			it('resolves every relative link', () => {
				expect(report.links.filter((finding) => finding.spec === entry.spec)).toEqual([])
			})

			it('links only to test files that exist', () => {
				expect(report.tests.filter((finding) => finding.spec === entry.spec)).toEqual([])
			})
		},
	)

	// The EXECUTED half. Every preceding check reads a name from guide or source text.
	// These cases run the flagship fences and assert the values their comments claim.
	describe('flagship fences', () => {
		const guideText = requireValue(files[GUIDE_SPEC], `Missing file: ${GUIDE_SPEC}`)

		it('warms and destroys the floor example through its public contract', async () => {
			const pool = createPool({
				create: () => new EventTarget(),
				min: 1,
				restarts: 1,
				watch: (resource, signal) =>
					new Promise<void>((resolve) => {
						resource.addEventListener('loss', () => resolve(), { once: true, signal })
						signal.addEventListener('abort', () => resolve(), { once: true })
					}),
			})
			try {
				await pool.start()
				expect(pool.idle).toBe(1)
				const token = await pool.acquire()
				expect(getEventListeners(token.value, 'loss')).toHaveLength(1)
				await token.destroy()
				expect(getEventListeners(token.value, 'loss')).toEqual([])
				expect(pool.active).toBe(0)
			} finally {
				await pool.destroy()
			}
			expect(pool.size).toBe(0)
		})

		it('carries every floor fence line in execution order', () => {
			expect(guideText).toContain(`import { createPool } from '@orkestrel/pool'

const pool = createPool({
	create: () => new EventTarget(),
	min: 1,
	restarts: 1,
	watch: (resource, signal) =>
		new Promise<void>((resolve) => {
			resource.addEventListener('loss', () => resolve(), { once: true, signal })
			signal.addEventListener('abort', () => resolve(), { once: true })
		}),
})
await pool.start()
const token = await pool.acquire()
await token.destroy()
await pool.destroy()`)
		})

		it('answers from the public boundary guards the patterns fence documents', () => {
			expect(isPoolLimit(4)).toBe(true)
			expect(isPoolLimit(Number.POSITIVE_INFINITY)).toBe(false)
			expect(isPoolSignal(new AbortController().signal)).toBe(true)

			const failure = new PoolError({ code: 'destroyed' })

			expect(isPoolError(failure)).toBe(true)
			expect(failure.code).toBe('destroyed')
		})

		it('carries the boundary fence lines the transcription copies', () => {
			// The presence guard beside the transcription proves the transcribed lines are still
			// the documented ones. Every line carrying a claim is bound here.
			expect(guideText).toContain('isPoolLimit(4) // true')
			expect(guideText).toContain('isPoolLimit(Infinity) // false: omit max for unbounded capacity')
			expect(guideText).toContain('isPoolSignal(new AbortController().signal) // true')
			expect(guideText).toContain("const failure = new PoolError({ code: 'destroyed' })")
			expect(guideText).toContain('if (isPoolError(failure)) console.error(failure.code)')
		})
	})
})

// Traces: src/core/Pool.ts:158-168
// Traces: src/core/Pool.ts:355-385
// Traces: src/core/Pool.ts:432-473
// Traces: src/core/Pool.ts:506-536
// Traces: src/core/Pool.ts:716-722
// Traces: src/core/Pool.ts:774-814

interface FloorOwedRestartState {
	lifecycle: 'open' | 'destroyed'
	started: boolean
	refilling: boolean
	owedUsed: boolean
	resources: number
	recordState: 'none' | 'idle' | 'leased' | 'destroying' | 'survivor'
	survivorPresent: boolean
	strikes: number
	owed: number
	owing: boolean
	epochMatch: boolean
	refillLifecycle: 'none' | 'open' | 'destroyed'
}

const state: FloorOwedRestartState = {
	lifecycle: 'open',
	started: false,
	refilling: false,
	owedUsed: false,
	resources: 0,
	recordState: 'none',
	survivorPresent: false,
	strikes: 0,
	owed: 0,
	owing: false,
	epochMatch: false,
	refillLifecycle: 'none',
}

export function startFloor(): void {
	if (state.lifecycle !== 'open' || state.started) return
	state.started = true
	if (state.strikes > 0) state.strikes = 0
}

export function startRefill(): void {
	if (state.lifecycle !== 'open' || !state.started || state.refilling) return
	if (state.resources >= 1) return
	if (state.strikes > 0 && state.owed === 0) return
	if (state.owed > 0) {
		state.owed = state.owed - 1
		state.owedUsed = true
	} else {
		state.owedUsed = false
	}
	state.refilling = true
	state.refillLifecycle = state.lifecycle
}

export function finishRefill(outcome: 'ok' | 'fail'): void {
	if (!state.refilling) return
	state.refilling = false
	state.owedUsed = false
	if (state.lifecycle !== 'open') return
	if (outcome === 'ok') {
		state.resources = state.resources + 1
		state.recordState = 'idle'
		state.epochMatch = true
	} else {
		if (state.strikes < 2) state.strikes = state.strikes + 1
		state.epochMatch = false
	}
}

export function grantLease(): void {
	if (state.lifecycle !== 'open' || state.recordState !== 'idle') return
	state.recordState = 'leased'
	if (state.epochMatch) state.strikes = 0
}

export function releaseLease(): void {
	if (state.lifecycle !== 'open' || state.recordState !== 'leased') return
	state.recordState = 'idle'
}

export function loseRecord(): void {
	if (state.lifecycle !== 'open') return
	if (state.recordState === 'idle') {
		state.recordState = 'destroying'
		if (state.strikes < 2) state.strikes = state.strikes + 1
		state.epochMatch = false
	} else if (state.recordState === 'leased') {
		state.recordState = 'destroying'
		state.owing = true
	}
}

export function finishDispose(outcome: 'ok' | 'fail'): void {
	if (state.recordState !== 'destroying') return
	if (outcome === 'fail') {
		state.recordState = 'survivor'
		state.survivorPresent = true
		state.owing = false
		return
	}
	state.resources = state.resources - 1
	state.recordState = 'none'
	if (state.owing && state.owed < 1) {
		state.owed = state.owed + 1
	}
	state.owing = false
}

export function destroyPool(): void {
	if (state.lifecycle === 'destroyed') return
	state.lifecycle = 'destroyed'
	if (state.recordState === 'idle' || state.recordState === 'leased') {
		state.recordState = 'destroying'
	}
}

export function resourcesWithinFloor(): boolean {
	return state.resources + (state.refilling ? 1 : 0) <= 1
}

export function noUnowedRefillWhenSpent(): boolean {
	return !state.refilling || state.strikes === 0 || state.owedUsed
}

export function noReplacementBesideSurvivor(): boolean {
	return !state.survivorPresent || !state.refilling
}

export function noRefillAfterTeardown(): boolean {
	return state.refillLifecycle !== 'destroyed'
}
